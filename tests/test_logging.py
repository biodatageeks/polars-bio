import subprocess
import sys
import textwrap
from pathlib import Path

import pytest


def _run_logging_script(script):
    result = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script)],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return result


@pytest.mark.parametrize("configured", [False, True])
def test_import_preserves_application_logging(configured):
    _run_logging_script(
        f"""
        import io
        import logging

        root = logging.getLogger()
        root.setLevel(logging.DEBUG)
        if {configured}:
            handler = logging.StreamHandler(io.StringIO())
            handler.setFormatter(logging.Formatter("application: %(message)s"))
            root.addHandler(handler)
        handlers = list(root.handlers)
        level = root.level

        import polars_bio

        assert root.handlers == handlers
        assert root.level == level
        assert logging.getLogger("polars_bio").level == logging.NOTSET
        assert logging.getLogger("polars_bio").getEffectiveLevel() == level
        """
    )


@pytest.mark.parametrize(
    ("level", "expected"),
    [
        ("debug", 10),
        ("info", 20),
        ("warn", 30),
        ("warning", 30),
        ("error", 40),
        ("critical", 50),
        ("INFO", 20),
    ],
)
def test_set_loglevel_preserves_application_logging(level, expected):
    _run_logging_script(
        f"""
        import io
        import logging
        import polars_bio as pb

        root = logging.getLogger()
        root.setLevel(logging.ERROR)
        handler = logging.StreamHandler(io.StringIO())
        formatter = logging.Formatter("application: %(message)s")
        handler.setFormatter(formatter)
        root.addHandler(handler)
        handlers = list(root.handlers)

        pb.set_loglevel({level!r})

        assert logging.getLogger("polars_bio").level == {expected}
        assert root.level == logging.ERROR
        assert root.handlers == handlers
        assert handler.formatter is formatter
        assert logging.getLogger("other_library").getEffectiveLevel() == logging.ERROR
        """
    )


@pytest.mark.parametrize("level", ["trace", "INVALID", ""])
def test_set_loglevel_rejects_invalid_levels_without_reconfiguring(level):
    _run_logging_script(
        f"""
        import logging
        import polars_bio as pb

        root = logging.getLogger()
        root.setLevel(logging.ERROR)
        handlers = list(root.handlers)
        logger = logging.getLogger("polars_bio")
        previous_level = logger.level
        try:
            pb.set_loglevel({level!r})
        except ValueError as error:
            assert str(error) == {level.lower()!r} + " is not a valid log level"
        else:
            raise AssertionError("Expected ValueError")
        assert logger.level == previous_level
        assert root.level == logging.ERROR
        assert root.handlers == handlers
        """
    )


@pytest.mark.parametrize("configure_first", [False, True])
def test_application_info_logging_is_independent_of_library_level(configure_first):
    result = _run_logging_script(
        f"""
        import io
        import logging
        import polars_bio as pb

        root = logging.getLogger()
        output = io.StringIO()
        handler = logging.StreamHandler(output)
        handler.setFormatter(logging.Formatter("application: %(message)s"))
        def configure_application():
            root.setLevel(logging.INFO)
            root.addHandler(handler)

        if {configure_first}:
            configure_application()
        pb.set_loglevel("warning")
        if not {configure_first}:
            configure_application()

        root.info("Application information")
        logging.getLogger("polars_bio").info("Filtered library information")
        logging.getLogger("polars_bio").warning("Library warning")
        assert output.getvalue().splitlines() == [
            "application: Application information", "application: Library warning"
        ]
        """
    )
    assert result.stderr == ""


def test_application_handler_receives_python_and_rust_logs_once():
    result = _run_logging_script(
        """
        import logging
        import polars_bio as pb

        records = []
        class CaptureHandler(logging.Handler):
            def emit(self, record):
                records.append(record)

        root = logging.getLogger()
        handler = CaptureHandler()
        root.addHandler(handler)
        root.setLevel(logging.ERROR)
        pb.set_loglevel("info")
        assert root.level == logging.ERROR
        logging.getLogger("polars_bio").info("Python library message")
        pb.register_fasta("tests/data/io/fasta/test.fasta", "logging_test")

        messages = [record.getMessage() for record in records]
        assert messages.count("Python library message") == 1
        native = [record for record in records if "registered for path:" in record.getMessage()]
        assert len(native) == 1
        assert native[0].name == "polars_bio"
        """
    )
    assert result.stderr == ""


@pytest.mark.parametrize(
    ("level", "configured"), [("info", True), ("warning", True), ("warning", False)]
)
def test_overlap_announcement_respects_library_level(level, configured):
    _run_logging_script(
        f"""
        import logging
        import polars as pl
        import polars_bio as pb

        records = []
        class CaptureHandler(logging.Handler):
            def emit(self, record):
                records.append(record)

        root = logging.getLogger()
        handler = CaptureHandler()
        if {configured}:
            root.addHandler(handler)
        root.setLevel(logging.INFO)
        handlers = list(root.handlers)
        pb.set_loglevel({level!r})

        left = pl.DataFrame({{"chrom": ["chr1"], "start": [1], "end": [3]}})
        right = pl.DataFrame({{"chrom": ["chr1"], "start": [2], "end": [4]}})
        left.config_meta.set(coordinate_system_zero_based=True)
        right.config_meta.set(coordinate_system_zero_based=True)
        assert pb.overlap(left, right, algorithm="Coitrees").collect().shape == (1, 6)

        announcement = "Optimizing into IntervalJoinExec using Coitrees algorithm"
        messages = [record for record in records if record.getMessage() == announcement]
        assert len(messages) == (1 if {level!r} == "info" else 0)
        if messages:
            assert messages[0].name == "polars_bio.range_op_io"
        if {configured}:
            root.info("Application information")
            assert sum(record.getMessage() == "Application information" for record in records) == 1
        assert root.level == logging.INFO
        assert root.handlers == handlers
        """
    )


def test_warning_remains_visible_without_application_handlers():
    result = _run_logging_script(
        """
        import logging
        import polars_bio

        logging.getLogger("polars_bio").warning("Library warning without handlers")
        """
    )
    assert result.stderr.count("Library warning without handlers") == 1


@pytest.mark.parametrize("level", ["warning", "info"])
def test_rust_dependency_logs_respect_library_level(level):
    # Issue #520: records from Rust dependency crates (here the interval-join
    # planner in datafusion-bio-function-ranges) used to land on top-level
    # Python loggers named after the crate, outside the ``polars_bio``
    # hierarchy, so ``pb.set_loglevel`` could not filter them.
    _run_logging_script(
        f"""
        import logging
        import polars as pl
        import polars_bio as pb

        records = []
        class CaptureHandler(logging.Handler):
            def emit(self, record):
                records.append(record)

        root = logging.getLogger()
        root.addHandler(CaptureHandler())
        root.setLevel(logging.DEBUG)
        pb.set_loglevel({level!r})

        left = pl.DataFrame({{"chrom": ["chr1"], "start": [1], "end": [3]}})
        right = pl.DataFrame({{"chrom": ["chr1"], "start": [2], "end": [4]}})
        left.config_meta.set(coordinate_system_zero_based=True)
        right.config_meta.set(coordinate_system_zero_based=True)
        result = pb.overlap(left, right, output_type="polars.DataFrame")
        assert result.shape == (1, 6)
        root.info("Application information")

        dependency = [
            (record.name, record.levelname, record.getMessage())
            for record in records
            if "datafusion_bio_function_ranges" in record.name
        ]
        if {level!r} == "warning":
            assert dependency == [], dependency
        else:
            assert dependency, "expected records from the ranges crate at info"
            outside = [
                entry for entry in dependency
                if not entry[0].startswith("polars_bio.datafusion_bio_function_ranges")
            ]
            assert outside == [], outside
        assert sum(record.getMessage() == "Application information" for record in records) == 1
        assert root.level == logging.DEBUG
        """
    )


def test_set_loglevel_applies_to_rust_logs_after_operations_ran():
    # The Rust bridge caches each logger's level on first use. Without a cache
    # reset, lowering the level after an operation ran at "warning" left the
    # Rust records filtered until the Python session was restarted.
    _run_logging_script(
        """
        import logging
        import polars as pl
        import polars_bio as pb

        records = []
        class CaptureHandler(logging.Handler):
            def emit(self, record):
                records.append(record)

        root = logging.getLogger()
        root.addHandler(CaptureHandler())
        root.setLevel(logging.DEBUG)

        left = pl.DataFrame({"chrom": ["chr1"], "start": [1], "end": [3]})
        right = pl.DataFrame({"chrom": ["chr1"], "start": [2], "end": [4]})
        left.config_meta.set(coordinate_system_zero_based=True)
        right.config_meta.set(coordinate_system_zero_based=True)

        def dependency_records(level):
            pb.set_loglevel(level)
            records.clear()
            result = pb.overlap(left, right, output_type="polars.DataFrame")
            assert result.shape == (1, 6)
            return [
                (record.name, record.levelname, record.getMessage())
                for record in records
                if "datafusion_bio_function_ranges" in record.name
            ]

        assert dependency_records("warning") == []
        assert dependency_records("info") != []
        assert dependency_records("warning") == []
        assert dependency_records("info") != []
        """
    )


@pytest.mark.parametrize("root_level", ["INFO", "WARNING"])
def test_default_level_follows_application_logging(root_level):
    # Without pb.set_loglevel, polars-bio sets no level of its own: Python and
    # Rust records are filtered by the application's logging configuration.
    _run_logging_script(
        f"""
        import logging
        import polars as pl
        import polars_bio as pb

        records = []
        class CaptureHandler(logging.Handler):
            def emit(self, record):
                records.append(record)

        root = logging.getLogger()
        root.addHandler(CaptureHandler())
        root.setLevel(logging.{root_level})

        left = pl.DataFrame({{"chrom": ["chr1"], "start": [1], "end": [3]}})
        right = pl.DataFrame({{"chrom": ["chr1"], "start": [2], "end": [4]}})
        left.config_meta.set(coordinate_system_zero_based=True)
        right.config_meta.set(coordinate_system_zero_based=True)
        result = pb.overlap(left, right, output_type="polars.DataFrame")
        assert result.shape == (1, 6)

        library = [
            (record.name, record.levelname, record.getMessage())
            for record in records
            if record.name == "polars_bio" or record.name.startswith("polars_bio.")
        ]
        if {root_level!r} == "INFO":
            names = {{name for name, _, _ in library}}
            assert "polars_bio.operation" in names, library
            assert any(
                name.startswith("polars_bio.datafusion_bio_function_ranges")
                for name in names
            ), library
        else:
            assert library == [], library
        """
    )


def test_rust_logs_follow_changes_to_inherited_root_level():
    _run_logging_script(
        """
        import logging
        import polars as pl
        import polars_bio as pb

        names = []
        class Capture(logging.Handler):
            def emit(self, record):
                if record.levelno == logging.INFO:
                    names.append(record.name)

        root = logging.getLogger()
        root.addHandler(Capture())
        frame = pl.DataFrame({"chrom": ["chr1"], "start": [1], "end": [3]})
        frame.config_meta.set(coordinate_system_zero_based=True)
        for level in [logging.WARNING, logging.INFO, logging.WARNING, logging.INFO]:
            root.setLevel(level)
            names.clear()
            pb.overlap(frame, frame, output_type="polars.DataFrame")
            enabled = level == logging.INFO
            assert ("polars_bio.operation" in names) == enabled, names
            assert any(
                n.startswith("polars_bio.datafusion_bio_function_ranges.")
                for n in names
            ) == enabled, names
        """
    )


@pytest.mark.parametrize("fmt", ["fasta", "fastq"])
def test_signed_urls_are_not_logged_or_used_as_table_names(fmt):
    _run_logging_script(
        f"""
        import io
        import logging
        import polars_bio as pb

        output = io.StringIO()
        logging.basicConfig(stream=output, level=logging.INFO)
        # Registration and schema discovery use the fixed schema without a fetch.
        url = "https://user:fakepassword@example.invalid/reads.{fmt}?sig=fakesignature"
        pb.register_{fmt}(url, "explicit_name")
        pb.scan_{fmt}(url).collect_schema()
        messages = output.getvalue().lower()
        assert "registered for path" in messages, messages
        assert "fakepassword" not in messages, messages
        assert "fakesignature" not in messages, messages
        assert pb.ctx.table_exist("reads")
        """
    )


def test_signed_http_reads_do_not_log_query_strings(tmp_path):
    # BED supports full HTTP collection through the shared OpenDAL layer.
    from functools import partial
    from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread
    from urllib.parse import unquote

    filename = "regions.bed"
    (tmp_path / filename).write_text("chr1\t1\t10\n")
    requests = []

    class Handler(SimpleHTTPRequestHandler):
        def translate_path(self, path):
            # OpenDAL may percent-encode the query as part of the object key.
            return super().translate_path(unquote(path))

        def do_GET(self):
            requests.append(unquote(self.path))
            super().do_GET()

        def log_message(self, *_args):
            pass

    handler = partial(Handler, directory=str(tmp_path))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}/{filename}?sig=fakesignature"
            _run_logging_script(
                f"""
                import io
                import logging
                import traceback
                import polars as pl
                import polars_bio as pb

                output = io.StringIO()
                logging.basicConfig(stream=output, level=logging.DEBUG)
                def read(path):
                    return pb.scan_bed(path, max_retries=0, timeout=10).collect()

                result = read({url!r})
                assert result["chrom"].to_list() == ["chr1"]
                missing = {url!r}.replace("regions.bed", "missing.bed")
                try:
                    read(missing)
                except pl.exceptions.ComputeError as error:
                    assert "[redacted]" in str(error), error
                    assert "fakesignature" not in traceback.format_exc().lower()
                else:
                    raise AssertionError("Expected the missing object to fail")
                messages = output.getvalue().lower()
                assert "opendal" in messages, messages
                assert "fakesignature" not in messages, [
                    line for line in messages.splitlines() if "fakesignature" in line
                ]
                """
            )
            assert any("sig=fakesignature" in path for path in requests), requests
        finally:
            server.shutdown()
            thread.join()
