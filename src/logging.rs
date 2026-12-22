//! Bridge from Rust `log` records to Python's `logging` module.

use std::borrow::Cow;

use log::{LevelFilter, Log, Metadata, Record};
use pyo3::prelude::*;
use pyo3_log::{Caching, Logger};

/// Root of the Python logger hierarchy that receives every Rust record.
const PYTHON_ROOT: &str = "polars_bio";

/// Most verbose level forwarded to Python; matches `pyo3_log`'s default.
const MAX_LEVEL: LevelFilter = LevelFilter::Debug;

/// Forwards Rust log records to Python loggers under `polars_bio`.
///
/// `pyo3_log` names the Python logger after the record's Rust target. On its
/// own that puts records from dependency crates on top-level loggers such as
/// `datafusion_bio_function_ranges.*`, which `pb.set_loglevel` does not govern
/// (#520). This wrapper rewrites the target first, so those records reach
/// `polars_bio.datafusion_bio_function_ranges.*` instead.
///
/// `pyo3_log::Logger::set_prefix` is not used because it would also move this
/// crate's own records from `polars_bio` to `polars_bio.polars_bio`.
struct PolarsBioLogger {
    inner: Logger,
}

/// Maps a Rust log target to one inside the `polars_bio` hierarchy.
///
/// Targets that are already `polars_bio` or below it are returned unchanged.
fn python_target(target: &str) -> Cow<'_, str> {
    match target.strip_prefix(PYTHON_ROOT) {
        Some(rest) if rest.is_empty() || rest.starts_with("::") => Cow::Borrowed(target),
        _ => Cow::Owned(format!("{PYTHON_ROOT}::{target}")),
    }
}

/// OpenDAL logs object paths without a scheme and can include both an
/// encoded request URI and the original path in the same error. Cut at the
/// earliest sensitive component, even if a full URL appears later.
#[pyfunction]
pub(crate) fn redact_url(mut message: String) -> String {
    // A plan may list many URLs. Scan for delimiters just once.
    let last_delimiter = message.rfind(['?', '#']);
    let url = message.match_indices("://").find_map(|(pos, _)| {
        let start = pos + 3;
        let rest = &message[start..];
        // An @ after the authority (e.g. an email in the diagnostic)
        // does not identify URL credentials. Check subsequent URLs too.
        let authority = rest.split('/').next().unwrap_or_default();
        (authority.contains('@') || last_delimiter.is_some_and(|i| i >= start)).then_some(start)
    });
    let query = message.match_indices('?').find_map(|(pos, _)| {
        // Preserve ordinary questions and standalone SQL placeholders.
        message[pos + 1..]
            .starts_with(|c: char| !c.is_whitespace())
            .then_some(pos)
    });
    if let Some(start) = [
        url,
        query,
        message.find("%3F"),
        message.find("%3f"),
        message.find("%23"),
    ]
    .into_iter()
    .flatten()
    .min()
    {
        message.truncate(start);
        message.push_str("[redacted]");
    }
    message
}

impl Log for PolarsBioLogger {
    fn enabled(&self, metadata: &Metadata) -> bool {
        let target = python_target(metadata.target());
        self.inner.enabled(
            &Metadata::builder()
                .level(metadata.level())
                .target(&target)
                .build(),
        )
    }

    fn log(&self, record: &Record) {
        let target = python_target(record.target());
        let message = redact_url(record.args().to_string());
        self.inner.log(
            &Record::builder()
                .args(format_args!("{message}"))
                .level(record.level())
                .target(&target)
                .module_path(record.module_path())
                .file(record.file())
                .line(record.line())
                .build(),
        );
    }

    fn flush(&self) {
        self.inner.flush();
    }
}

/// Installs the bridge as this extension module's Rust logger.
///
/// The `log` crate's global logger is a static inside this module's binary, so
/// a logger installed by another extension module, such as the `datafusion`
/// Python package with its own `pyo3_log`, does not collide with this one.
pub(crate) fn init(py: Python<'_>) -> PyResult<()> {
    // Python invalidates its level cache when the application reconfigures
    // logging. Caching levels again here would miss inherited level changes.
    let inner = Logger::new(py, Caching::Loggers)?;
    if log::set_boxed_logger(Box::new(PolarsBioLogger { inner })).is_ok() {
        log::set_max_level(MAX_LEVEL);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{python_target, redact_url};

    #[test]
    fn credentials_are_removed_from_embedded_urls() {
        for url in [
            "https://bucket.invalid/file?sig=secret",
            "s3://user:secret@bucket/file",
            "https://bucket.invalid/file#secret",
            "path=reads.fastq?sig=secret: stat started",
            "path: reads.fasta?sig=secret, url: https://host/reads.fasta?sig=secret",
            "regions.bed%3Fsig%3Dsecret",
            "regions.bed%3fsig%3dsecret",
            "path=regions.bed%23secret: stat started",
            "s3://bucket/plain and https://user:secret@host/file",
        ] {
            let message = redact_url(format!("Reading {url}"));
            assert!(message.starts_with("Reading "));
            assert!(!message.contains("secret"));
        }
        for plain in [
            "Reading s3://bucket/file",
            "Loaded https://bucket.example.com/file, owner: john@example.com",
            "where x = ? and y = ?",
            "Retry?",
        ] {
            assert_eq!(redact_url(plain.to_string()), plain);
        }
    }

    #[test]
    fn dependency_targets_move_under_polars_bio() {
        assert_eq!(
            python_target("datafusion_bio_function_ranges::physical_planner"),
            "polars_bio::datafusion_bio_function_ranges::physical_planner"
        );
        assert_eq!(python_target("datafusion"), "polars_bio::datafusion");
    }

    #[test]
    fn own_targets_are_unchanged() {
        assert_eq!(python_target("polars_bio"), "polars_bio");
        assert_eq!(python_target("polars_bio::scan"), "polars_bio::scan");
    }

    #[test]
    fn crates_that_only_share_the_name_prefix_are_moved() {
        assert_eq!(
            python_target("polars_bio_extra::reader"),
            "polars_bio::polars_bio_extra::reader"
        );
    }
}
