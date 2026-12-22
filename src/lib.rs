mod structure;
// Global allocator (issue #402), selected by Cargo features; exactly one is linked.
// mimalloc is the default (restores the pre-0.32 allocator lost via datafusion-python
// default-features = false). jemalloc is opt-in and takes precedence when requested,
// except on Windows/MSVC where tikv-jemallocator is unsupported and mimalloc is used.
#[cfg(all(
    feature = "mimalloc",
    not(all(feature = "jemalloc", not(target_env = "msvc")))
))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

mod context;
mod fastqc;
mod logging;
mod operation;
mod option;
mod pileup;
mod scan;
mod seq_plugin;
mod utils;
mod write;

use std::string::ToString;
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::RecordBatchReader;
use datafusion::arrow::ffi_stream::ArrowArrayStreamReader;
use datafusion::arrow::pyarrow::PyArrowType;
use datafusion::dataframe::DataFrame;
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion_bio_format_core::object_storage::ObjectStorageOptions;
use datafusion_bio_format_vcf::table_provider::describe_fields;
use datafusion_python::dataframe::PyDataFrame;
use log::{debug, error, info};
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use tokio::runtime::Runtime;

use crate::context::PyBioSessionContext;
use crate::operation::do_range_operation;
use crate::option::{
    pyobject_storage_options_to_object_storage_options, BamReadOptions, BamWriteOptions,
    BedReadOptions, BgenReadOptions, BigBedReadOptions, BigWigReadOptions, BioTable,
    CoolReadOptions, CramReadOptions, CramWriteOptions, FastaReadOptions, FastaWriteOptions,
    FastqReadOptions, FastqWriteOptions, FilterOp, GenBankReadOptions, GffReadOptions,
    GtfReadOptions, InputFormat, MsaReadOptions, OutputFormat, OverlapOutputMode, PairsReadOptions,
    PgenReadOptions, PileupOptions, PyObjectStorageOptions, RangeOp, RangeOptions, ReadOptions,
    VcfReadOptions, VcfWriteOptions, VcfZarrReadOptions, WriteOptions,
};
use crate::scan::{
    maybe_register_table, register_frame, register_frame_from_arrow_stream,
    register_frame_from_arrow_stream_single_partition, register_frame_from_batches, register_table,
};

const LEFT_TABLE: &str = "s1";
const RIGHT_TABLE: &str = "s2";
const DEFAULT_COLUMN_NAMES: [&str; 3] = ["contig", "start", "end"];

/// Deregister the given range-operation input tables before they are
/// registered again. A call without names reuses the fixed `s1`/`s2`, so this
/// drops whatever a previous call registered there. Calls from Python pass
/// fresh names; `release_range_tables` takes their tables out when they end.
///
/// MUST be called while the GIL is held. The dropped tables may hold Arrow
/// batches whose buffers are owned by Python (imported over the Arrow C Data
/// Interface from polars/pyarrow); their FFI release callback runs
/// `_PyObject_Free`, which is only safe under the GIL. Doing this here — instead
/// of letting the re-registration drop them inside a `py.detach` block on a
/// GIL-free worker thread — is what prevents the issue #395 segfault, while
/// keeping the batches themselves zero-copy.
fn deregister_range_tables(py_ctx: &PyBioSessionContext, left_table: &str, right_table: &str) {
    let ctx = &py_ctx.ctx;
    let _ = ctx.deregister_table(left_table);
    let _ = ctx.deregister_table(right_table);
}

/// Input tables of finished range executions. They are taken out of the
/// session as soon as the execution ends, so a table that the user registers
/// later under the same name is never touched. The providers themselves are
/// kept until the next execution: aborted DataFusion tasks may still hold
/// their Python-owned batches, and the last reference must be dropped under
/// the GIL (issue #395).
static RELEASED_RANGE_TABLES: Mutex<Vec<Arc<dyn TableProvider>>> = Mutex::new(Vec::new());

/// Deregister the input tables of a finished range execution and keep
/// their providers until `drop_released_range_tables`. Called with the GIL.
#[pyfunction]
fn release_range_tables(py_ctx: &PyBioSessionContext, table_names: Vec<String>) {
    let mut released = RELEASED_RANGE_TABLES.lock().unwrap();
    for name in table_names {
        if let Ok(Some(table)) = py_ctx.ctx.deregister_table(&name) {
            released.push(table);
        }
    }
}

/// Drop the providers kept by `release_range_tables`. Called with the GIL.
#[pyfunction]
fn drop_released_range_tables() {
    let released = std::mem::take(&mut *RELEASED_RANGE_TABLES.lock().unwrap());
    drop(released);
}

/// Input table names of one range operation. Python passes names of its own:
/// the providers resolve the names only when the plan is executed, so two
/// plans run at once must not share `s1`/`s2`.
fn range_table_names(table_names: Option<(String, String)>) -> (String, String) {
    table_names.unwrap_or_else(|| (LEFT_TABLE.to_string(), RIGHT_TABLE.to_string()))
}

#[pyfunction]
#[pyo3(signature = (py_ctx, df1, df2, range_options, limit=None, table_names=None))]
fn range_operation_frame(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    df1: PyArrowType<ArrowArrayStreamReader>,
    df2: PyArrowType<ArrowArrayStreamReader>,
    range_options: RangeOptions,
    limit: Option<usize>,
    table_names: Option<(String, String)>,
) -> PyResult<PyDataFrame> {
    let (left_table, right_table) = range_table_names(table_names);
    // Consume Arrow streams WITH GIL held to avoid segfault.
    // Arrow FFI streams exported from Python may require GIL access for callbacks.
    let schema1 = df1.0.schema();
    let batches1 = df1
        .0
        .collect::<Result<Vec<datafusion::arrow::array::RecordBatch>, datafusion::arrow::error::ArrowError>>()
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    let schema2 = df2.0.schema();
    let batches2 = df2
        .0
        .collect::<Result<Vec<datafusion::arrow::array::RecordBatch>, datafusion::arrow::error::ArrowError>>()
        .map_err(|e| PyValueError::new_err(e.to_string()))?;

    // Drop any previously-registered s1/s2 tables while the GIL is held (issue #395).
    // The batches held by those tables keep their buffers alive through the Arrow
    // C Data Interface, and for Python-exported inputs (polars/pyarrow) the FFI
    // release callback runs `_PyObject_Free` — which corrupts memory unless the GIL
    // is held. If the drop instead happened inside the `py.detach` below (on a
    // GIL-free DataFusion worker thread) it segfaults non-deterministically. The
    // registration inside `py.detach` then has nothing left to drop off-GIL. This
    // keeps the imported batches zero-copy: the only unsafe moment is the *drop*,
    // which we now always perform here under the GIL.
    deregister_range_tables(py_ctx, &left_table, &right_table);

    // Now release GIL for the actual computation (registration and join)
    #[allow(clippy::useless_conversion)]
    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;
        register_frame_from_batches(py_ctx, batches1, schema1, left_table.clone());
        register_frame_from_batches(py_ctx, batches2, schema2, right_table.clone());
        match limit {
            Some(l) => Ok(PyDataFrame::new(
                do_range_operation(ctx, &rt, range_options, left_table, right_table)
                    .limit(0, Some(l))
                    .map_err(|e| PyValueError::new_err(e.to_string()))?,
            )),
            _ => {
                let df = do_range_operation(ctx, &rt, range_options, left_table, right_table);
                let py_df = PyDataFrame::new(df);
                Ok(py_df)
            },
        }
    })
}

/// Execute a range operation with Arrow C Stream inputs from LazyFrames.
/// Uses ArrowStreamExportable (Polars >= 1.37.1) for GIL-free streaming.
///
/// This function accepts Arrow C Streams directly, which are extracted from
/// Polars LazyFrames via their `__arrow_c_stream__()` method. The streams
/// are consumed with GIL held (required for Arrow FFI export), but all
/// subsequent batch processing happens in pure Rust without GIL.
#[pyfunction]
#[pyo3(signature = (py_ctx, stream1, stream2, schema1, schema2, range_options, limit=None, table_names=None))]
#[allow(clippy::too_many_arguments)]
fn range_operation_lazy(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    stream1: PyArrowType<ArrowArrayStreamReader>,
    stream2: PyArrowType<ArrowArrayStreamReader>,
    schema1: PyArrowType<arrow::datatypes::Schema>,
    schema2: PyArrowType<arrow::datatypes::Schema>,
    range_options: RangeOptions,
    limit: Option<usize>,
    table_names: Option<(String, String)>,
) -> PyResult<PyDataFrame> {
    let (left_table, right_table) = range_table_names(table_names);
    let schema1 = Arc::new(schema1.0);
    let schema2 = Arc::new(schema2.0);

    // Extract the stream readers (this consumes them)
    let reader1 = stream1.0;
    let reader2 = stream2.0;

    // Drop any previously-registered s1/s2 tables while the GIL is held (issue #395).
    // A prior *eager* overlap leaves Python-owned Arrow batches under these names;
    // dropping them inside the `py.detach` below (on a GIL-free worker thread) runs
    // `_PyObject_Free` off-GIL and segfaults. Deregistering here removes them under
    // the GIL, so the registration inside `py.detach` has nothing left to drop.
    deregister_range_tables(py_ctx, &left_table, &right_table);

    // Release GIL for the actual computation (registration and join)
    // The Arrow C Streams have been extracted - no more Python interaction needed
    py.detach(|| {
        let rt = Runtime::new().map_err(|e| PyValueError::new_err(e.to_string()))?;
        let ctx = &py_ctx.ctx;

        register_frame_from_arrow_stream(py_ctx, reader1, schema1, left_table.clone());
        register_frame_from_arrow_stream(py_ctx, reader2, schema2, right_table.clone());

        match limit {
            Some(l) => Ok(PyDataFrame::new(
                do_range_operation(ctx, &rt, range_options, left_table, right_table)
                    .limit(0, Some(l))
                    .map_err(|e| PyValueError::new_err(e.to_string()))?,
            )),
            _ => {
                let df = do_range_operation(ctx, &rt, range_options, left_table, right_table);
                Ok(PyDataFrame::new(df))
            },
        }
    })
}

#[pyfunction]
#[pyo3(signature = (py_ctx, df_path_or_table1, df_path_or_table2, range_options, read_options1=None, read_options2=None, limit=None, table_names=None))]
#[allow(clippy::too_many_arguments)]
fn range_operation_scan(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    df_path_or_table1: String,
    df_path_or_table2: String,
    range_options: RangeOptions,
    read_options1: Option<ReadOptions>,
    read_options2: Option<ReadOptions>,
    limit: Option<usize>,
    table_names: Option<(String, String)>,
) -> PyResult<PyDataFrame> {
    let (left_table, right_table) = range_table_names(table_names);
    // Drop any previously-registered s1/s2 tables while the GIL is held (issue #395).
    // File-path overlaps re-register s1/s2 inside the `py.detach` below (via
    // `maybe_register_table` -> `register_table` -> `deregister_table`). If the
    // previous call was an eager DataFrame overlap, those names still hold
    // Python-owned Arrow batches, and dropping them off-GIL there hits the same
    // `_PyObject_Free` hazard. Deregistering here under the GIL closes that path.
    deregister_range_tables(py_ctx, &left_table, &right_table);

    #[allow(clippy::useless_conversion)]
    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;
        let left_table =
            maybe_register_table(df_path_or_table1, &left_table, read_options1, ctx, &rt);
        let right_table =
            maybe_register_table(df_path_or_table2, &right_table, read_options2, ctx, &rt);
        match limit {
            Some(l) => Ok(PyDataFrame::new(
                do_range_operation(ctx, &rt, range_options, left_table, right_table)
                    .limit(0, Some(l))
                    .map_err(|e| PyValueError::new_err(e.to_string()))?,
            )),
            _ => Ok(PyDataFrame::new(do_range_operation(
                ctx,
                &rt,
                range_options,
                left_table,
                right_table,
            ))),
        }
    })
}

#[pyfunction]
#[pyo3(signature = (py_ctx, path, name, input_format, read_options=None))]
fn py_register_table(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    path: String,
    name: Option<String>,
    input_format: InputFormat,
    read_options: Option<ReadOptions>,
) -> PyResult<BioTable> {
    #[allow(clippy::useless_conversion)]
    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;

        let table_name = name.unwrap_or_else(|| default_table_name(&path, &input_format));
        rt.block_on(register_table(
            ctx,
            &path,
            &table_name,
            input_format.clone(),
            read_options,
        ))
        .map_err(|e| PyValueError::new_err(format!("Failed to register table: {e}")))?;
        match rt.block_on(ctx.table(&table_name)) {
            Ok(table) => {
                let schema = table.schema().as_arrow();
                info!("Table: {} registered for path: {}", table_name, path);
                let bio_table = BioTable {
                    name: table_name,
                    format: input_format,
                    path,
                };
                debug!("Schema: {:?}", schema);
                Ok(bio_table)
            },
            Err(e) => {
                error!("Failed to register table for path {}: {:?}", path, e);
                Err(PyValueError::new_err(format!(
                    "Failed to register table: {}",
                    e
                )))
            },
        }
    })
}

/// The name under which `py_register_table` registers a path without a name.
#[pyfunction]
fn py_default_table_name(path: String, input_format: InputFormat) -> String {
    default_table_name(&path, &input_format)
}

fn default_table_name(path: &str, input_format: &InputFormat) -> String {
    // A generated name appears separately in schema and query logs. Exclude
    // URL signatures before looking for the filename (a token can contain /).
    let path = if let Some((_, url)) = path.split_once("://") {
        let path = url.split(['?', '#']).next().unwrap_or(url);
        // An authority-only URL can include userinfo in its last component.
        if path.contains('/') {
            path
        } else {
            path.rsplit_once('@').map_or(path, |(_, host)| host)
        }
    } else {
        path
    };
    if *input_format == InputFormat::Cool {
        // Cooler URIs address a group inside the file
        // (contacts.mcool::/resolutions/10000): derive the default
        // table name from the file component, stripping the whole
        // .mcool/.cool suffix so the name is SQL-usable (the generic
        // path would yield "10000" or "contacts_m").
        return cooler_default_table_name(path);
    }
    let path = path.to_lowercase();
    let extension = format!(".{input_format}").to_lowercase();
    path.rsplit('/')
        .next()
        .unwrap()
        .replace(&extension, "")
        .replace(".", "_")
        .replace("-", "_")
}

fn cooler_default_table_name(path: &str) -> String {
    let path = path.to_lowercase();
    let file = path
        .split_once("::")
        .map_or(path.as_str(), |(file, _)| file);
    // Recognize both separators on every host so Windows paths remain usable
    // even when they arrive through a cross-platform client or test harness.
    let base = file.rsplit(['/', '\\']).next().unwrap_or(file);
    let stem = base
        .strip_suffix(".mcool")
        .or_else(|| base.strip_suffix(".cool"))
        .unwrap_or(base);
    let mut name = String::with_capacity(stem.len());
    let mut previous_was_underscore = false;
    for character in stem.chars() {
        let character = if character.is_ascii_alphanumeric() || character == '_' {
            character
        } else {
            '_'
        };
        if character == '_' {
            if previous_was_underscore {
                continue;
            }
            previous_was_underscore = true;
        } else {
            previous_was_underscore = false;
        }
        name.push(character);
    }
    let mut name = name.trim_matches('_').to_string();
    if name.is_empty() {
        return "cooler".to_string();
    }
    let starts_with_digit = name.as_bytes()[0].is_ascii_digit();
    let uppercase = name.to_ascii_uppercase();
    let is_sql_keyword =
        datafusion::sql::sqlparser::keywords::ALL_KEYWORDS.contains(&uppercase.as_str());
    if starts_with_digit || is_sql_keyword {
        name.insert_str(0, "cool_");
    }
    name
}

#[cfg(test)]
mod cooler_table_name_tests {
    use super::cooler_default_table_name;

    #[test]
    fn derives_name_from_posix_uri_file_component() {
        assert_eq!(
            cooler_default_table_name("/data/My-Contacts.mcool::/resolutions/10000"),
            "my_contacts"
        );
    }

    #[test]
    fn derives_name_from_windows_path() {
        assert_eq!(
            cooler_default_table_name(r"C:\data\My-Contacts.cool"),
            "my_contacts"
        );
    }

    #[test]
    fn sanitizes_invalid_identifier_characters_and_leading_digits() {
        assert_eq!(
            cooler_default_table_name("/data/123 contacts! (final).cool"),
            "cool_123_contacts_final"
        );
    }

    #[test]
    fn avoids_sql_keywords_and_empty_names() {
        assert_eq!(cooler_default_table_name("select.cool"), "cool_select");
        assert_eq!(cooler_default_table_name("---.cool"), "cooler");
    }
}

/// Test helper: register one Arrow C stream input and return the physical partition count.
///
/// This exercises the same streaming-table registration path used by LazyFrame-backed
/// range operations, but keeps the surface area small for Python unit tests.
#[pyfunction(name = "_debug_arrow_stream_partition_count")]
#[pyo3(signature = (py_ctx, stream, schema))]
fn py_debug_arrow_stream_partition_count(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    stream: PyArrowType<ArrowArrayStreamReader>,
    schema: PyArrowType<arrow::datatypes::Schema>,
) -> PyResult<usize> {
    let stream_reader = stream.0;
    let schema = Arc::new(schema.0);
    let table_name = format!("_debug_stream_{}", rand::random::<u32>());

    py.detach(|| {
        let rt = Runtime::new().map_err(|e| PyValueError::new_err(e.to_string()))?;
        let ctx = &py_ctx.ctx;

        register_frame_from_arrow_stream(py_ctx, stream_reader, schema, table_name.clone());

        let partition_count = rt
            .block_on(async {
                let df = ctx
                    .table(&table_name)
                    .await
                    .map_err(|e| format!("Failed to access debug table: {}", e))?;
                let logical_plan = df.logical_plan().clone();
                let physical_plan = ctx
                    .state()
                    .create_physical_plan(&logical_plan)
                    .await
                    .map_err(|e| format!("Failed to build debug physical plan: {}", e))?;
                Ok::<usize, String>(physical_plan.output_partitioning().partition_count())
            })
            .map_err(PyRuntimeError::new_err)?;

        ctx.deregister_table(&table_name)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

        Ok(partition_count)
    })
}

#[pyfunction]
#[pyo3(signature = (py_ctx, sql_text))]
fn py_read_sql(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    sql_text: String,
) -> PyResult<PyDataFrame> {
    #[allow(clippy::useless_conversion)]
    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;
        let df = rt
            .block_on(ctx.sql(&sql_text))
            .map_err(|e| PyValueError::new_err(format!("SQL query failed: {}", e)))?;
        Ok(PyDataFrame::new(df))
    })
}

#[pyfunction]
#[pyo3(signature = (py_ctx, table_name))]
fn py_read_table(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    table_name: String,
) -> PyResult<PyDataFrame> {
    #[allow(clippy::useless_conversion)]
    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;
        let df = rt.block_on(ctx.table(&table_name)).map_err(|e| {
            PyValueError::new_err(format!("Failed to read table '{}': {}", table_name, e))
        })?;
        Ok(PyDataFrame::new(df))
    })
}

/// Get the schema of a registered table without materializing data.
///
/// This function extracts the Arrow schema from a table registered in DataFusion
/// without executing any queries or reading data. It enables metadata extraction
/// from file-backed tables (VCF, FASTQ, etc.) without loading the entire file
/// into memory, which is critical for large genomics files.
///
/// # Arguments
/// * `py_ctx` - The PyBioSessionContext containing the DataFusion context
/// * `table_name` - Name of the registered table
///
/// # Returns
/// PyArrow schema with all field metadata preserved
///
/// # Example
/// ```python
/// from polars_bio.polars_bio import py_register_table, py_get_table_schema
/// from polars_bio.context import ctx
///
/// # Register VCF table (no data read yet)
/// table = py_register_table(ctx, "large.vcf", None, InputFormat.Vcf, None)
///
/// # Get schema without materializing (lightweight operation)
/// schema = py_get_table_schema(ctx, table.name)
///
/// # Extract metadata from schema
/// vcf_metadata = extract_vcf_metadata_from_schema(schema)
/// ```
#[pyfunction]
#[pyo3(signature = (py_ctx, table_name))]
fn py_get_table_schema(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    table_name: String,
) -> PyResult<PyArrowType<datafusion::arrow::datatypes::Schema>> {
    py.detach(|| {
        let rt = Runtime::new()
            .map_err(|e| PyValueError::new_err(format!("Failed to create runtime: {}", e)))?;
        let ctx = &py_ctx.ctx;

        // Get table from context
        let table = rt.block_on(ctx.table(&table_name)).map_err(|e| {
            PyValueError::new_err(format!("Failed to get table '{}': {}", table_name, e))
        })?;

        // Extract schema without reading data
        let schema = table.schema();
        let arrow_schema = schema.as_arrow();

        info!(
            "Extracted schema for table '{}' without materializing data",
            table_name
        );
        debug!("Schema: {:?}", arrow_schema);

        Ok(PyArrowType((*arrow_schema).clone()))
    })
}

#[pyfunction]
#[pyo3(signature = (py_ctx, path, object_storage_options=None))]
fn py_describe_vcf(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    path: String,
    object_storage_options: Option<PyObjectStorageOptions>,
) -> PyResult<PyDataFrame> {
    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;
        let base_options =
            pyobject_storage_options_to_object_storage_options(object_storage_options)
                .unwrap_or_default();

        // Set specific options for describe, overriding base options
        let desc_object_storage_options = ObjectStorageOptions {
            chunk_size: Some(8),
            concurrent_fetches: Some(1),
            ..base_options
        };
        info!("{}", desc_object_storage_options);

        let df = rt
            .block_on(async {
                let rb = describe_fields(&path, Some(desc_object_storage_options))
                    .await
                    .map_err(|e| format!("Failed to describe VCF/BCF: {}", e))?;
                let mem_table = MemTable::try_new(rb.schema().clone(), vec![vec![rb]])
                    .map_err(|e| format!("Failed to create memory table: {}", e))?;
                let random_table_name = format!("vcf_schema_{}", rand::random::<u32>());
                ctx.register_table(random_table_name.clone(), Arc::new(mem_table))
                    .map_err(|e| format!("Failed to register table: {}", e))?;
                let df = ctx
                    .table(random_table_name)
                    .await
                    .map_err(|e| format!("Failed to get table: {}", e))?;
                Ok::<DataFrame, String>(df)
            })
            .map_err(|e| PyRuntimeError::new_err(format!("VCF schema extraction failed: {}", e)))?;
        Ok(PyDataFrame::new(df))
    })
}

#[pyfunction]
#[pyo3(signature = (py_ctx, path))]
fn py_describe_vcf_zarr(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    path: String,
) -> PyResult<PyDataFrame> {
    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;
        let rb = datafusion_bio_format_vcf::zarr::describe_fields(path).map_err(|e| {
            PyRuntimeError::new_err(format!("VCF Zarr schema extraction failed: {e}"))
        })?;
        let mem_table = MemTable::try_new(rb.schema().clone(), vec![vec![rb]])
            .map_err(|e| PyRuntimeError::new_err(format!("Failed to create memory table: {e}")))?;
        let table_name = format!("vcf_zarr_schema_{}", rand::random::<u32>());
        let df = rt
            .block_on(async {
                ctx.register_table(table_name.clone(), Arc::new(mem_table))
                    .map_err(|e| format!("Failed to register table: {e}"))?;
                ctx.table(table_name)
                    .await
                    .map_err(|e| format!("Failed to get table: {e}"))
            })
            .map_err(PyRuntimeError::new_err)?;
        Ok(PyDataFrame::new(df))
    })
}

fn finite_f64_decimal_parts(value: f64) -> Option<(i128, u32)> {
    if !value.is_finite() {
        return None;
    }
    let representation = value.to_string();
    let (mantissa, exponent) = if let Some((mantissa, exponent)) = representation
        .split_once('e')
        .or_else(|| representation.split_once('E'))
    {
        (mantissa, exponent.parse::<i32>().ok()?)
    } else {
        (representation.as_str(), 0_i32)
    };
    let (negative, mantissa) = mantissa
        .strip_prefix('-')
        .map_or((false, mantissa), |unsigned| (true, unsigned));
    let fractional_digits = mantissa
        .split_once('.')
        .map_or(0_u32, |(_, fractional)| fractional.len() as u32);
    let digits = mantissa.replace('.', "");
    let mut coefficient = digits.parse::<i128>().ok()?;
    if negative {
        coefficient = coefficient.checked_neg()?;
    }
    let mut scale = i32::try_from(fractional_digits).ok()? - exponent;
    if scale < 0 {
        coefficient = coefficient.checked_mul(10_i128.checked_pow(scale.unsigned_abs())?)?;
        scale = 0;
    }
    while scale > 0 && coefficient % 10 == 0 {
        coefficient /= 10;
        scale -= 1;
    }
    Some((coefficient, u32::try_from(scale).ok()?))
}

fn cooler_sum_decimal_parts(
    sum: datafusion_bio_format_cooler::CoolerCollectionSum,
) -> Option<(i128, u32)> {
    use datafusion_bio_format_cooler::CoolerCollectionSum;
    match sum {
        CoolerCollectionSum::Int64(value) => Some((i128::from(value), 0)),
        CoolerCollectionSum::UInt64(value) => Some((i128::from(value), 0)),
        CoolerCollectionSum::Float64(value) => finite_f64_decimal_parts(value),
    }
}

fn exact_cooler_sum_decimals(
    sums: &[Option<datafusion_bio_format_cooler::CoolerCollectionSum>],
) -> Option<(Vec<Option<i128>>, i8)> {
    let parts = sums
        .iter()
        .map(|sum| match sum {
            None => Some(None),
            Some(sum) => cooler_sum_decimal_parts(*sum).map(Some),
        })
        .collect::<Option<Vec<_>>>()?;
    let scale = parts
        .iter()
        .filter_map(|parts| parts.map(|(_, scale)| scale))
        .max()
        .unwrap_or(0);
    let scale = i8::try_from(scale).ok()?;
    let output_scale = u32::try_from(scale).ok()?;
    let values = parts
        .into_iter()
        .map(|parts| match parts {
            None => Some(None),
            Some((coefficient, value_scale)) => {
                let adjustment = output_scale.checked_sub(value_scale)?;
                coefficient
                    .checked_mul(10_i128.checked_pow(adjustment)?)
                    .map(Some)
            },
        })
        .collect::<Option<Vec<_>>>()?;
    Some((values, scale))
}

fn cooler_sum_string(sum: datafusion_bio_format_cooler::CoolerCollectionSum) -> String {
    use datafusion_bio_format_cooler::CoolerCollectionSum;
    match sum {
        CoolerCollectionSum::Int64(value) => value.to_string(),
        CoolerCollectionSum::UInt64(value) => value.to_string(),
        CoolerCollectionSum::Float64(value) => value.to_string(),
    }
}

#[cfg(test)]
mod cooler_sum_tests {
    use super::{exact_cooler_sum_decimals, finite_f64_decimal_parts};
    use datafusion_bio_format_cooler::CoolerCollectionSum;

    #[test]
    fn converts_finite_floats_to_shortest_exact_decimal_parts() {
        assert_eq!(finite_f64_decimal_parts(124_193.5), Some((1_241_935, 1)));
        assert_eq!(finite_f64_decimal_parts(1.25e-7), Some((125, 9)));
        assert_eq!(finite_f64_decimal_parts(f64::INFINITY), None);
    }

    #[test]
    fn aligns_mixed_float_and_wide_integer_sums_without_rounding() {
        let sums = [
            Some(CoolerCollectionSum::Float64(124_193.5)),
            Some(CoolerCollectionSum::Int64(9_007_199_254_740_993)),
        ];
        assert_eq!(
            exact_cooler_sum_decimals(&sums),
            Some((vec![Some(1_241_935), Some(90_071_992_547_409_930)], 1))
        );
    }
}

#[pyfunction]
#[pyo3(signature = (py_ctx, path))]
fn py_describe_cool(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    path: String,
) -> PyResult<PyDataFrame> {
    use datafusion::arrow::array::{
        ArrayRef, Decimal128Array, Float64Array, Int64Array, StringArray, UInt64Array,
    };
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion_bio_format_cooler::CoolerCollectionSum;
    py.detach(|| {
        let ctx = &py_ctx.ctx;
        let collections = datafusion_bio_format_cooler::list_data_collections(&path)
            .map_err(|e| PyRuntimeError::new_err(format!("Cooler describe failed: {e}")))?;
        let has_float_sum = collections.iter().any(|collection| {
            matches!(collection.sum, Some(CoolerCollectionSum::Float64(_)))
        });
        let has_unsigned_sum = collections.iter().any(|collection| {
            matches!(collection.sum, Some(CoolerCollectionSum::UInt64(_)))
        });
        let has_signed_sum = collections.iter().any(|collection| {
            matches!(collection.sum, Some(CoolerCollectionSum::Int64(_)))
        });
        let has_negative_sum = collections.iter().any(|collection| {
            matches!(collection.sum, Some(CoolerCollectionSum::Int64(value)) if value < 0)
        });
        let sums = collections
            .iter()
            .map(|collection| collection.sum)
            .collect::<Vec<_>>();
        let requires_heterogeneous_sum =
            (has_float_sum && (has_signed_sum || has_unsigned_sum))
                || (has_unsigned_sum && has_negative_sum);
        let (sum_type, sum_array): (DataType, ArrayRef) = if requires_heterogeneous_sum {
            if let Some((values, scale)) = exact_cooler_sum_decimals(&sums) {
                match Decimal128Array::from(values).with_precision_and_scale(38, scale) {
                    Ok(array) => (DataType::Decimal128(38, scale), Arc::new(array)),
                    Err(_) => {
                        let values = sums
                            .iter()
                            .map(|sum| sum.map(cooler_sum_string))
                            .collect::<Vec<_>>();
                        (DataType::Utf8, Arc::new(StringArray::from(values)))
                    },
                }
            } else {
                let values = sums
                    .iter()
                    .map(|sum| sum.map(cooler_sum_string))
                    .collect::<Vec<_>>();
                (DataType::Utf8, Arc::new(StringArray::from(values)))
            }
        } else if has_float_sum {
            let values = sums
                .iter()
                .map(|sum| match sum {
                    None => None,
                    Some(CoolerCollectionSum::Float64(value)) => Some(*value),
                    Some(_) => unreachable!(),
                })
                .collect::<Vec<_>>();
            (DataType::Float64, Arc::new(Float64Array::from(values)))
        } else if has_unsigned_sum {
            let values = collections
                .iter()
                .map(|collection| match collection.sum {
                    None => Ok(None),
                    Some(CoolerCollectionSum::UInt64(value)) => Ok(Some(value)),
                    Some(CoolerCollectionSum::Int64(value)) => u64::try_from(value)
                        .map(Some)
                        .map_err(|_| {
                            PyRuntimeError::new_err(format!(
                                "Cooler describe cannot combine negative sum {value} with unsigned sums"
                            ))
                        }),
                    Some(CoolerCollectionSum::Float64(_)) => unreachable!(),
                })
                .collect::<PyResult<Vec<_>>>()?;
            (DataType::UInt64, Arc::new(UInt64Array::from(values)))
        } else {
            let values = collections
                .iter()
                .map(|collection| match collection.sum {
                    None => Ok(None),
                    Some(CoolerCollectionSum::Int64(value)) => Ok(Some(value)),
                    Some(CoolerCollectionSum::UInt64(value)) => i64::try_from(value)
                        .map(Some)
                        .map_err(|_| {
                            PyRuntimeError::new_err(format!(
                                "Cooler sum {value} exceeds the Int64 range"
                            ))
                        }),
                    Some(CoolerCollectionSum::Float64(_)) => unreachable!(),
                })
                .collect::<PyResult<Vec<_>>>()?;
            (DataType::Int64, Arc::new(Int64Array::from(values)))
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("group_path", DataType::Utf8, false),
            Field::new("resolution", DataType::Int64, true),
            Field::new("bin_type", DataType::Utf8, true),
            Field::new("format_version", DataType::Int64, true),
            Field::new("assembly", DataType::Utf8, true),
            Field::new("nbins", DataType::Int64, true),
            Field::new("nnz", DataType::Int64, true),
            Field::new("sum", sum_type, true),
            Field::new("nchroms", DataType::Int64, false),
        ]));
        let rb = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(
                    collections.iter().map(|c| c.group_path.clone()),
                )),
                Arc::new(Int64Array::from_iter(
                    collections.iter().map(|c| c.bin_size),
                )),
                Arc::new(StringArray::from_iter(
                    collections.iter().map(|c| c.bin_type.clone()),
                )),
                Arc::new(Int64Array::from_iter(
                    collections.iter().map(|c| c.format_version),
                )),
                Arc::new(StringArray::from_iter(
                    collections.iter().map(|c| c.assembly.clone()),
                )),
                Arc::new(Int64Array::from_iter(collections.iter().map(|c| c.nbins))),
                Arc::new(Int64Array::from_iter(collections.iter().map(|c| c.nnz))),
                sum_array,
                Arc::new(Int64Array::from_iter_values(
                    collections.iter().map(|c| c.nchroms),
                )),
            ],
        )
        .map_err(|e| PyRuntimeError::new_err(format!("Failed to build describe batch: {e}")))?;
        // Construct the DataFrame directly from its batch. Registering this
        // one-shot metadata result in the shared SessionContext would retain a
        // new randomly named table after every describe_cool call.
        let df = ctx
            .read_batch(rb)
            .map_err(|e| PyRuntimeError::new_err(format!("Failed to read describe batch: {e}")))?;
        Ok(PyDataFrame::new(df))
    })
}

/// Alignment-level `#=GF` / `#=GC` annotations of a Stockholm file, one row per
/// annotation line, without materialising any sequence.
#[pyfunction]
#[pyo3(signature = (py_ctx, path, object_storage_options=None))]
fn py_describe_sto(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    path: String,
    object_storage_options: Option<PyObjectStorageOptions>,
) -> PyResult<PyDataFrame> {
    py.detach(|| {
        let ctx = &py_ctx.ctx;
        let opts = pyobject_storage_options_to_object_storage_options(object_storage_options);
        let rt = Runtime::new().map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        let rb = rt
            .block_on(datafusion_bio_format_msa::read_stockholm_annotations(
                path, opts,
            ))
            .map_err(|e| PyRuntimeError::new_err(format!("Stockholm describe failed: {e}")))?;
        // Same reasoning as describe_cool: build the DataFrame from the batch
        // rather than registering a throwaway table in the shared context.
        let df = ctx
            .read_batch(rb)
            .map_err(|e| PyRuntimeError::new_err(format!("Failed to read describe batch: {e}")))?;
        Ok(PyDataFrame::new(df))
    })
}

fn quote_sql_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

#[pyfunction]
#[pyo3(signature = (py_ctx, name, query))]
fn py_register_view(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    name: String,
    query: String,
) -> PyResult<()> {
    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;
        let quoted_name = quote_sql_identifier(&name);
        rt.block_on(ctx.sql(&format!(
            "CREATE OR REPLACE VIEW {} AS {}",
            quoted_name, query
        )))
        .map_err(|e| PyValueError::new_err(format!("Failed to create view '{}': {}", name, e)))?;
        Ok(())
    })
}

#[pyfunction]
#[pyo3(signature = (py_ctx, name, df))]
fn py_from_polars(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    name: String,
    df: PyArrowType<ArrowArrayStreamReader>,
) {
    py.detach(|| {
        register_frame(py_ctx, df, name);
    })
}

/// Write a DataFrame to a file in the specified format.
///
/// # Arguments
/// * `py_ctx` - The PyBioSessionContext
/// * `df` - Arrow stream reader containing the DataFrame data
/// * `path` - Output file path
/// * `output_format` - Output format (Vcf or Fastq)
/// * `write_options` - Optional write options
///
/// # Returns
/// The number of rows written
#[pyfunction]
#[pyo3(signature = (py_ctx, sql, path, output_format, write_options=None))]
fn py_write_from_sql(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    sql: String,
    path: String,
    output_format: OutputFormat,
    write_options: Option<WriteOptions>,
) -> PyResult<u64> {
    py.detach(|| {
        let rt = Runtime::new().map_err(|e| PyValueError::new_err(e.to_string()))?;
        let ctx = &py_ctx.ctx;

        rt.block_on(async {
            // Execute SQL to get DataFrame
            let df = ctx
                .sql(&sql)
                .await
                .map_err(|e| PyValueError::new_err(format!("SQL execution failed: {}", e)))?;

            // Write directly from DataFusion DataFrame
            let row_count = crate::write::write_table(ctx, df, &path, output_format, write_options)
                .await
                .map_err(|e| PyValueError::new_err(e.to_string()))?;

            Ok(row_count)
        })
    })
}

/// Build a VCF multisample `genotypes` target type where nested string fields
/// use Utf8 (required by the current VCF writer implementation).
fn vcf_genotypes_utf8_type(
    data_type: &datafusion::arrow::datatypes::DataType,
) -> Option<datafusion::arrow::datatypes::DataType> {
    use datafusion::arrow::datatypes::{DataType, Field};
    use std::sync::Arc;

    let (item_field, is_large_list) = match data_type {
        DataType::List(item) => (item, false),
        DataType::LargeList(item) => (item, true),
        _ => return None,
    };

    let genotype_fields = match item_field.data_type() {
        DataType::Struct(fields) => fields,
        _ => return None,
    };

    let field_with_type_preserving_meta = |source: &Arc<Field>, target_type: DataType| {
        let mut new_field = Field::new(source.name(), target_type, source.is_nullable());
        let source_meta = source.metadata();
        if !source_meta.is_empty() {
            new_field = new_field.with_metadata(source_meta.clone());
        }
        Arc::new(new_field)
    };

    let mut new_genotype_fields: Vec<Arc<Field>> = Vec::with_capacity(genotype_fields.len());

    for field in genotype_fields.iter() {
        if field.name() == "sample_id" {
            new_genotype_fields.push(field_with_type_preserving_meta(field, DataType::Utf8));
            continue;
        }

        if field.name() == "values" {
            if let DataType::Struct(value_fields) = field.data_type() {
                let mut new_value_fields: Vec<Arc<Field>> = Vec::with_capacity(value_fields.len());
                for value_field in value_fields.iter() {
                    let value_type = match value_field.data_type() {
                        DataType::Utf8View | DataType::LargeUtf8 | DataType::Utf8 => DataType::Utf8,
                        other => other.clone(),
                    };
                    new_value_fields.push(field_with_type_preserving_meta(value_field, value_type));
                }

                let values_type = DataType::Struct(new_value_fields.into());
                new_genotype_fields.push(field_with_type_preserving_meta(field, values_type));
                continue;
            }
        }

        new_genotype_fields.push(Arc::new(field.as_ref().clone()));
    }

    let item_type = DataType::Struct(new_genotype_fields.into());
    let new_item_field = field_with_type_preserving_meta(item_field, item_type);

    if is_large_list {
        Some(DataType::LargeList(new_item_field))
    } else {
        Some(DataType::List(new_item_field))
    }
}

#[pyfunction]
#[pyo3(signature = (py_ctx, df, path, output_format, write_options=None))]
fn py_write_table(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    df: PyArrowType<ArrowArrayStreamReader>,
    path: String,
    output_format: OutputFormat,
    write_options: Option<WriteOptions>,
) -> PyResult<u64> {
    let PyArrowType(stream_reader) = df;
    let schema = stream_reader.schema();
    let temp_table_name = format!("_write_stream_{}", rand::random::<u32>());

    py.detach(move || {
        let rt = Runtime::new().map_err(|e| PyValueError::new_err(e.to_string()))?;
        let ctx = &py_ctx.ctx;

        // Register a streaming table backed directly by the Arrow C Stream.
        // This avoids materializing all batches in Python and lets DataFusion
        // pull data on demand without the GIL.
        //
        // Writes intentionally keep Arrow-stream inputs single-partition even when
        // the session target_partitions is > 1. The downstream write path coalesces
        // to one partition to emit a single file, but that coalescing does not
        // preserve row order across parallel input partitions.
        register_frame_from_arrow_stream_single_partition(
            py_ctx,
            stream_reader,
            schema.clone(),
            temp_table_name.clone(),
        );

        rt.block_on(async {
            let mut df = ctx
                .table(&temp_table_name)
                .await
                .map_err(|e| PyValueError::new_err(e.to_string()))?;

            // Convert string columns for bio format compatibility
            // - BAM/CRAM formats expect Utf8 (not LargeUtf8)
            // - VCF/FASTQ formats expect LargeUtf8
            // - Utf8View is not supported by any format yet
            use datafusion::arrow::datatypes::DataType;
            use datafusion::logical_expr::{Cast, Expr};
            use datafusion::prelude::*;

            let schema = df.schema().inner();
            let mut select_exprs = Vec::new();

            // Determine target string type based on output format
            let target_string_type = match output_format {
                OutputFormat::Bam | OutputFormat::Sam | OutputFormat::Cram => DataType::Utf8,
                OutputFormat::Vcf | OutputFormat::Fasta | OutputFormat::Fastq => {
                    DataType::LargeUtf8
                },
            };

            for field in schema.fields().iter() {
                // Use qualified column name with proper quoting for special characters
                // Format: table."column" to handle uppercase/special chars
                let qualified_name = format!("{}.\"{}\"", temp_table_name, field.name());

                // VCF multisample writer currently expects nested `genotypes` string fields
                // as Utf8 (not LargeUtf8/Utf8View). Cast the full nested type explicitly.
                if matches!(output_format, OutputFormat::Vcf) && field.name() == "genotypes" {
                    if let Some(target_type) = vcf_genotypes_utf8_type(field.data_type()) {
                        let expr =
                            Expr::Cast(Cast::new(Box::new(col(qualified_name)), target_type))
                                .alias(field.name());
                        select_exprs.push(expr);
                        continue;
                    }
                }

                match field.data_type() {
                    DataType::Utf8View | DataType::LargeUtf8 | DataType::Utf8 => {
                        // Cast all string types to the target type for this format
                        let expr = Expr::Cast(Cast::new(
                            Box::new(col(qualified_name)),
                            target_string_type.clone(),
                        ))
                        .alias(field.name());
                        select_exprs.push(expr);
                    },
                    _ => {
                        // Keep as-is but remove table prefix
                        select_exprs.push(col(qualified_name).alias(field.name()));
                    },
                }
            }

            // Always apply select to remove table prefix and cast types
            df = df
                .select(select_exprs)
                .map_err(|e| PyValueError::new_err(format!("Failed to cast Utf8View: {}", e)))?;

            let row_count = crate::write::write_table(ctx, df, &path, output_format, write_options)
                .await
                .map_err(|e| PyValueError::new_err(e.to_string()))?;

            ctx.deregister_table(&temp_table_name)
                .map_err(|e| PyValueError::new_err(e.to_string()))?;

            Ok(row_count)
        })
    })
}

/// Register a pileup depth table without executing any query.
///
/// Creates a BAM/CRAM provider wrapped in a DepthTableProvider and registers
/// it in the DataFusion context. Returns the table name so the Python side
/// can query it lazily via `register_io_source`.
#[pyfunction]
#[pyo3(signature = (py_ctx, path, pileup_options=None))]
fn py_register_pileup_table(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    path: String,
    pileup_options: Option<PileupOptions>,
) -> PyResult<String> {
    py.detach(|| {
        let rt = Runtime::new()?;
        let ctx = &py_ctx.ctx;
        let config = pileup::pileup_options_to_config(pileup_options);
        let binary_cigar = config.binary_cigar;
        let zero_based = config.zero_based;

        let table_name = rt
            .block_on(async {
                let path_lower = path.to_lowercase();
                let provider: Arc<dyn datafusion::datasource::TableProvider> =
                    if path_lower.ends_with(".cram") {
                        let p = datafusion_bio_format_cram::table_provider::CramTableProvider::new(
                            path.clone(),
                            None,
                            None,
                            zero_based,
                            None,
                            binary_cigar,
                            false,
                            0,
                            None,
                        )
                        .await
                        .map_err(|e| format!("Failed to create CRAM provider: {}", e))?;
                        Arc::new(p)
                    } else {
                        // BAM or SAM
                        let p = datafusion_bio_format_bam::table_provider::BamTableProvider::new(
                            path.clone(),
                            None,
                            zero_based,
                            None,
                            binary_cigar,
                            false,
                            0,
                            None,
                        )
                        .await
                        .map_err(|e| format!("Failed to create BAM provider: {}", e))?;
                        Arc::new(p)
                    };

                let depth_provider = pileup::DepthTableProvider::new(provider, config);
                let table_name = format!("_pileup_{}", rand::random::<u64>());
                ctx.register_table(&table_name, Arc::new(depth_provider))
                    .map_err(|e| format!("Failed to register depth table: {}", e))?;
                // No execution — just register and return the name
                Ok::<String, String>(table_name)
            })
            .map_err(|e| {
                PyRuntimeError::new_err(format!("Pileup table registration failed: {}", e))
            })?;

        info!(
            "Registered pileup depth table '{}' for path: {}",
            table_name, path
        );
        Ok(table_name)
    })
}

/// Register a fastqc tidy-output table for a FASTQ file and return its name.
///
/// The FASTQ provider is synchronous, so no tokio runtime is required here
/// (unlike the alignment providers used by `py_register_pileup_table`).
#[pyfunction]
fn py_register_fastqc_table(
    py: Python<'_>,
    py_ctx: &PyBioSessionContext,
    path: String,
    modules: Option<Vec<String>>,
) -> PyResult<String> {
    py.detach(|| {
        let ctx = &py_ctx.ctx;

        // Validate module selection eagerly for a clean Python error.
        datafusion_bio_function_fastqc::ModuleSet::build(modules.as_deref())
            .map_err(|e| PyValueError::new_err(format!("{e}")))?;

        let fq = datafusion_bio_format_fastq::table_provider::FastqTableProvider::new(
            path.clone(),
            None,
        )
        .map_err(|e| PyRuntimeError::new_err(format!("Failed to create FASTQ provider: {e}")))?;

        let provider = crate::fastqc::FastqcTableProvider::new(Arc::new(fq), modules);
        let table_name = format!("_fastqc_{}", rand::random::<u64>());
        ctx.register_table(&table_name, Arc::new(provider))
            .map_err(|e| {
                PyRuntimeError::new_err(format!("Failed to register fastqc table: {e}"))
            })?;

        info!(
            "Registered fastqc table '{}' for path: {}",
            table_name, path
        );
        Ok(table_name)
    })
}

/// The real `numpy.ndarray` type, looked up once.
///
/// `numpy.ndarray` is a module attribute a caller can rebind, so reading it on
/// every call would let a process that rebinds it before the first matrix read
/// choose what counts as an array. Caching narrows that to the first call.
/// It does not close it, and cannot: the buffer protocol is what would ask
/// CPython instead of the object, and `Py_buffer` only entered the limited API
/// in 3.11 while `datafusion-python` enables bare `abi3`, pinning this build's
/// floor at 3.10. What is left is worth having anyway — every accident these
/// checks catch is an ordinary array with the wrong dtype, a stride, or a
/// read-only flag, and code that rebinds NumPy's internals to reach the
/// decoder is code that could already call `ctypes.memset` on any address it
/// likes.
static NDARRAY_TYPE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

/// Validates a NumPy destination and returns the address to decode into.
///
/// The array is inspected through its Python attributes rather than through
/// `Py_buffer`, for the limited-API reason above, and the raw address stays on
/// this side of the boundary: the caller passes the array, never a number a
/// decoder would write to. The type is compared by identity rather than with
/// `isinstance`, since a subclass can answer every attribute below through
/// `__getattr__`.
///
/// Failing here costs one attribute walk per matrix read, against a decode
/// measured in seconds.
fn validated_destination(
    destination: &Bound<'_, PyAny>,
    expected_dtype: &str,
    expected_align: usize,
    expected_length: usize,
) -> PyResult<usize> {
    let py = destination.py();
    let ndarray = NDARRAY_TYPE
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            Ok(py.import("numpy")?.getattr("ndarray")?.unbind())
        })?
        .bind(py);
    if !destination.get_type().as_any().is(ndarray) {
        return Err(PyTypeError::new_err(format!(
            "matrix destination must be a numpy.ndarray, not {}",
            destination.get_type().name()?
        )));
    }
    let dtype = destination.getattr("dtype")?.str()?.to_string();
    if dtype != expected_dtype {
        return Err(PyValueError::new_err(format!(
            "matrix destination has dtype {dtype}, expected {expected_dtype}"
        )));
    }
    let flags = destination.getattr("flags")?;
    if !flags.getattr("c_contiguous")?.extract::<bool>()? {
        return Err(PyValueError::new_err(
            "matrix destination must be C-contiguous",
        ));
    }
    if !flags.getattr("writeable")?.extract::<bool>()? {
        return Err(PyValueError::new_err("matrix destination must be writable"));
    }
    // C-contiguous and writable do not imply aligned: an array built over a
    // `bytearray` at a non-zero offset has both flags and an address `f32`
    // cannot legally be read from. `from_raw_parts_mut` requires alignment, so
    // decoding into one would be undefined behaviour rather than a slow read.
    if !flags.getattr("aligned")?.extract::<bool>()? {
        return Err(PyValueError::new_err("matrix destination must be aligned"));
    }
    let length = destination.getattr("size")?.extract::<usize>()?;
    if length != expected_length {
        return Err(PyValueError::new_err(format!(
            "matrix destination holds {length} values; expected {expected_length}"
        )));
    }
    let address = destination
        .getattr("ctypes")?
        .getattr("data")?
        .extract::<usize>()?;
    // The flag is NumPy's word for it; this is the property the unsafe code
    // actually needs, checked directly.
    if address % expected_align != 0 {
        return Err(PyValueError::new_err(format!(
            "matrix destination is at {address:#x}, not {expected_align}-byte aligned"
        )));
    }
    Ok(address)
}

/// An open PGEN fileset, read as a dense matrix.
///
/// Exists as a handle rather than one call because the caller must learn the
/// shape before it can allocate the array to decode into, and reopening the
/// fileset to answer that would parse the 108 MB PVAR a second time.
///
/// `read_into` takes the destination array itself and validates it through the
/// buffer protocol before decoding. It used to take the address as an integer,
/// leaving the checks to `read_pgen_matrix` in `io.py` — but the class is
/// importable, so any caller could reach the raw form and hand a decoder an
/// arbitrary address.
#[pyclass(name = "PgenMatrixReader")]
struct PyPgenMatrixReader {
    inner: scan::OpenPgenMatrix,
}

#[pymethods]
impl PyPgenMatrixReader {
    #[new]
    fn new(path: String, options: PgenReadOptions) -> PyResult<Self> {
        scan::OpenPgenMatrix::open(path, &options)
            .map(|inner| Self { inner })
            .map_err(|error| PyValueError::new_err(error.to_string()))
    }

    /// `(variants, samples)` — the shape the decode will fill.
    fn shape(&self) -> (usize, usize) {
        self.inner.shape()
    }

    /// Selected sample names, in column order.
    fn sample_names(&self) -> Vec<String> {
        self.inner.sample_names()
    }

    /// Fills `destination`, an `int64` NumPy array, with the row positions.
    fn positions_into(&self, destination: &Bound<'_, PyAny>) -> PyResult<()> {
        // Keep the GIL through validation and filling, just as in read_into:
        // releasing it would let another Python thread resize destination with
        // refcheck=False and invalidate its allocation before the final write.
        let (variants, _) = self.inner.shape();
        let address =
            validated_destination(destination, "int64", std::mem::align_of::<i64>(), variants)?;
        // SAFETY: `address` came from `destination`, checked just above to hold
        // `variants` writable, C-contiguous, aligned `int64`s, and the GIL is
        // held for the fill, so the array cannot be resized or freed meanwhile.
        let out = unsafe { std::slice::from_raw_parts_mut(address as *mut i64, variants) };
        self.inner
            .positions_into(out)
            .map_err(|error| PyValueError::new_err(error.to_string()))
    }

    /// Decodes one genotype field into `destination`, a NumPy array.
    fn read_into(
        &self,
        field: String,
        destination: &Bound<'_, PyAny>,
        threads: usize,
        missing: f64,
    ) -> PyResult<()> {
        let (dtype, align) = match field.as_str() {
            "ALT_COUNT" => ("int8", std::mem::align_of::<i8>()),
            "DS" => ("float32", std::mem::align_of::<f32>()),
            other => {
                return Err(PyValueError::new_err(format!(
                    "read_pgen_matrix supports ALT_COUNT and DS, not {other}"
                )))
            },
        };
        let (variants, samples) = self.inner.shape();
        let length = variants.saturating_mul(samples);
        let address = validated_destination(destination, dtype, align, length)?;
        // The GIL is held for the decode. It used to be released, on the
        // reasoning that the provider runs its own threads and holding it would
        // serialize them — which is wrong twice over: those threads never touch
        // Python, so the GIL does not slow them, and releasing it lets another
        // Python thread call `destination.resize(..., refcheck=False)` between
        // the checks above and the write below, freeing the buffer this address
        // points into. Holding it costs other Python threads the duration of
        // the decode and buys the address staying valid for it.
        // SAFETY: `address` came from `destination`, checked just above to hold
        // `length` writable, C-contiguous, aligned elements of `dtype`. The GIL
        // is held for the whole decode, so no Python code can resize or free
        // the array while it is written to.
        unsafe {
            self.inner
                .read_into(&field, address as *mut u8, length, threads, missing)
        }
        .map_err(|error| PyValueError::new_err(error.to_string()))
    }
}

/// An open BGEN, read as a dense dosage matrix.
///
/// The BGEN counterpart of [`PyPgenMatrixReader`], with the same handle shape
/// and the same checked destination: `read_into` takes the array itself and
/// validates it through the buffer protocol before decoding.
#[pyclass(name = "BgenMatrixReader")]
struct PyBgenMatrixReader {
    inner: scan::OpenBgenMatrix,
}

#[pymethods]
impl PyBgenMatrixReader {
    #[new]
    fn new(path: String, options: BgenReadOptions) -> PyResult<Self> {
        scan::OpenBgenMatrix::open(path, &options)
            .map(|inner| Self { inner })
            .map_err(|error| PyValueError::new_err(error.to_string()))
    }

    /// `(variants, samples)` — the shape the decode will fill.
    fn shape(&self) -> (usize, usize) {
        self.inner.shape()
    }

    /// Selected sample names, in column order.
    fn sample_names(&self) -> Vec<String> {
        self.inner.sample_names()
    }

    /// Variant start positions, in row order.
    fn positions(&self) -> Vec<u64> {
        self.inner.positions()
    }

    /// Decodes the dosages into `destination`, a `float32` NumPy array.
    fn read_into(
        &self,
        destination: &Bound<'_, PyAny>,
        threads: usize,
        missing: f64,
    ) -> PyResult<()> {
        let (variants, samples) = self.inner.shape();
        let length = variants.saturating_mul(samples);
        let address =
            validated_destination(destination, "float32", std::mem::align_of::<f32>(), length)?;
        // Held, not released — see `PyPgenMatrixReader::read_into` for why.
        // SAFETY: `address` came from `destination`, checked just above to hold
        // `length` writable, C-contiguous, aligned `f32`s. The GIL is held for
        // the whole decode, so no Python code can resize or free the array
        // while it is written to.
        unsafe {
            self.inner
                .read_into(address as *mut u8, length, threads, missing)
        }
        .map_err(|error| PyValueError::new_err(error.to_string()))
    }
}

#[pymodule]
fn polars_bio(py: Python, m: &Bound<PyModule>) -> PyResult<()> {
    logging::init(py)?;
    m.add_function(wrap_pyfunction!(logging::redact_url, m)?)?;
    m.add_function(wrap_pyfunction!(range_operation_frame, m)?)?;
    m.add_function(wrap_pyfunction!(range_operation_lazy, m)?)?;
    m.add_function(wrap_pyfunction!(range_operation_scan, m)?)?;
    m.add_function(wrap_pyfunction!(release_range_tables, m)?)?;
    m.add_function(wrap_pyfunction!(drop_released_range_tables, m)?)?;
    m.add_function(wrap_pyfunction!(py_register_table, m)?)?;
    m.add_function(wrap_pyfunction!(py_default_table_name, m)?)?;
    m.add_function(wrap_pyfunction!(py_debug_arrow_stream_partition_count, m)?)?;
    m.add_function(wrap_pyfunction!(py_read_table, m)?)?;
    m.add_class::<PyPgenMatrixReader>()?;
    m.add_class::<PyBgenMatrixReader>()?;
    m.add_function(wrap_pyfunction!(py_read_sql, m)?)?;
    m.add_class::<structure::PyStructureReadOptions>()?;
    m.add_function(wrap_pyfunction!(structure::py_scan_structure, m)?)?;
    m.add_function(wrap_pyfunction!(py_get_table_schema, m)?)?;
    m.add_function(wrap_pyfunction!(py_describe_vcf, m)?)?;
    m.add_function(wrap_pyfunction!(py_describe_vcf_zarr, m)?)?;
    m.add_function(wrap_pyfunction!(py_describe_cool, m)?)?;
    m.add_function(wrap_pyfunction!(py_describe_sto, m)?)?;
    m.add_function(wrap_pyfunction!(py_register_view, m)?)?;
    m.add_function(wrap_pyfunction!(py_from_polars, m)?)?;
    m.add_function(wrap_pyfunction!(py_write_table, m)?)?;
    m.add_function(wrap_pyfunction!(py_write_from_sql, m)?)?;
    m.add_function(wrap_pyfunction!(scan::py_describe_bam, m)?)?;
    m.add_function(wrap_pyfunction!(scan::py_describe_cram, m)?)?;
    m.add_function(wrap_pyfunction!(py_register_pileup_table, m)?)?;
    m.add_function(wrap_pyfunction!(py_register_fastqc_table, m)?)?;
    m.add_class::<PyBioSessionContext>()?;
    m.add_class::<FilterOp>()?;
    m.add_class::<RangeOp>()?;
    m.add_class::<OverlapOutputMode>()?;
    m.add_class::<RangeOptions>()?;
    m.add_class::<InputFormat>()?;
    m.add_class::<OutputFormat>()?;
    m.add_class::<ReadOptions>()?;
    m.add_class::<WriteOptions>()?;
    m.add_class::<GffReadOptions>()?;
    m.add_class::<GtfReadOptions>()?;
    m.add_class::<VcfReadOptions>()?;
    m.add_class::<VcfZarrReadOptions>()?;
    m.add_class::<VcfWriteOptions>()?;
    m.add_class::<FastqReadOptions>()?;
    m.add_class::<FastqWriteOptions>()?;
    m.add_class::<BamReadOptions>()?;
    m.add_class::<BamWriteOptions>()?;
    m.add_class::<CramReadOptions>()?;
    m.add_class::<CramWriteOptions>()?;
    m.add_class::<BedReadOptions>()?;
    m.add_class::<BigWigReadOptions>()?;
    m.add_class::<CoolReadOptions>()?;
    m.add_class::<BigBedReadOptions>()?;
    m.add_class::<FastaReadOptions>()?;
    m.add_class::<MsaReadOptions>()?;
    m.add_class::<GenBankReadOptions>()?;
    m.add_class::<FastaWriteOptions>()?;
    m.add_class::<PairsReadOptions>()?;
    m.add_class::<BgenReadOptions>()?;
    m.add_class::<PgenReadOptions>()?;
    m.add_class::<PileupOptions>()?;
    m.add_class::<PyObjectStorageOptions>()?;
    Ok(())
}
