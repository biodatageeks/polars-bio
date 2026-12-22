"""
A `datafusion.DataFrame` returned by a range operation over files is executed
only later. A second such call must not change the input of the first one.
Before the fix, both calls registered their files as the fixed `s1`/`s2`, so
the first DataFrame read the files of the second call.
"""

import polars as pl

import polars_bio as pb

COLS = ["chrom", "start", "end"]


def _rows(df):
    return sorted(map(tuple, df.rows()))


def test_first_datafusion_output_reads_its_own_files(tmp_path):
    pl.DataFrame({"chrom": ["chr1", "chr1"], "start": [10, 100], "end": [50, 200]}).write_parquet(tmp_path / "a.parquet")
    pl.DataFrame({"chrom": ["chr1"], "start": [40], "end": [60]}).write_parquet(tmp_path / "b.parquet")
    pl.DataFrame({"chrom": ["chr2", "chr2"], "start": [1, 500], "end": [20, 600]}).write_parquet(tmp_path / "c.parquet")
    pl.DataFrame({"chrom": ["chr2"], "start": [550], "end": [700]}).write_parquet(tmp_path / "d.parquet")

    first = pb.overlap(
        str(tmp_path / "a.parquet"),
        str(tmp_path / "b.parquet"),
        cols1=COLS,
        cols2=COLS,
        output_type="datafusion.DataFrame",
    )
    second = pb.overlap(
        str(tmp_path / "c.parquet"),
        str(tmp_path / "d.parquet"),
        cols1=COLS,
        cols2=COLS,
        output_type="datafusion.DataFrame",
    )

    # [10, 50) overlaps [40, 60) on chr1; [500, 600) overlaps [550, 700) on chr2.
    assert _rows(first.to_polars()) == [("chr1", 10, 50, "chr1", 40, 60)]
    assert _rows(second.to_polars()) == [("chr2", 500, 600, "chr2", 550, 700)]
