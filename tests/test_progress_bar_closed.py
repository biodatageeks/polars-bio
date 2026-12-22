"""The processed-rows bar is closed when its stream of batches ends."""

import polars as pl
import pytest

import polars_bio as pb
import polars_bio.io as pb_io
import polars_bio.pileup_op as pb_pileup
import polars_bio.range_op_io as pb_range
import polars_bio.utils as pb_utils

BAM = "tests/data/io/bam/NA12878_10k.bam"


@pytest.fixture
def bars(monkeypatch, tmp_path):
    """Record every bar polars-bio creates, with strong references.

    Holding the bars keeps a finalizer from removing them from tqdm's
    registry, so only an explicit `close()` can do so.
    """
    monkeypatch.delenv("TQDM_DISABLE", raising=False)
    pb.set_progress_bar(True)
    created = []
    for mod in (pb_io, pb_range, pb_utils, pb_pileup):
        orig = mod.row_progress_bar

        def wrapper(orig=orig, name=mod.__name__):
            bar = orig()
            created.append((name, bar))
            return bar

        monkeypatch.setattr(mod, "row_progress_bar", wrapper)
    return created


def _assert_closed(created, module):
    mine = [bar for name, bar in created if name == module]
    assert mine, f"no bar was created in {module}"
    for bar in mine:
        assert bar not in type(bar)._instances
        assert bar.disable


def _bed(tmp_path):
    path = tmp_path / "a.bed"
    path.write_text("chr1\t10\t20\nchr1\t30\t40\n")
    return str(path)


def test_scan_closes_bar(bars, tmp_path):
    df = pb.scan_bed(_bed(tmp_path)).collect()
    assert df.height == 2
    _assert_closed(bars, "polars_bio.io")


def test_scan_with_limit_closes_bar(bars, tmp_path):
    df = pb.scan_bed(_bed(tmp_path)).head(1).collect()
    assert df.height == 1
    _assert_closed(bars, "polars_bio.io")


def test_range_operation_closes_bar(bars):
    d1 = pl.DataFrame({"chrom": ["chr1", "chr1"], "start": [10, 30], "end": [20, 40]})
    d2 = pl.DataFrame({"chrom": ["chr1"], "start": [15], "end": [35]})
    d1.config_meta.set(coordinate_system_zero_based=True)
    d2.config_meta.set(coordinate_system_zero_based=True)
    out = pb.overlap(d1, d2, output_type="polars.LazyFrame").collect()
    assert out.height == 2
    _assert_closed(bars, "polars_bio.range_op_io")


def test_sql_closes_bar(bars):
    df = pb.sql("SELECT 1 AS x UNION ALL SELECT 2 AS x").collect()
    assert sorted(df["x"].to_list()) == [1, 2]
    _assert_closed(bars, "polars_bio.io")


def test_utils_lazy_scan_closes_bar(bars):
    from polars_bio.context import ctx
    from polars_bio.polars_bio import py_read_sql

    query = py_read_sql(ctx, "SELECT 1 AS x UNION ALL SELECT 2 AS x")
    df = pb_utils._lazy_scan(query).collect()
    assert sorted(df["x"].to_list()) == [1, 2]
    _assert_closed(bars, "polars_bio.utils")


def test_depth_closes_bar(bars):
    df = pb.depth(BAM).collect()
    assert df.height > 0
    _assert_closed(bars, "polars_bio.pileup_op")
