"""register_* honours the coordinate system setting (issue #536).

Before the fix, the register_* functions for VCF, BCF, GFF, GTF, BED, BAM,
SAM and CRAM never passed ``zero_based`` to their read options, so the Rust
default (0-based) applied and ``pb.sql`` returned starts shifted by one from
``scan_*`` in the default 1-based mode. ``register_pairs`` always returned
1-based coordinates and ignored both the global setting and any override.

Each case registers a file, reads its coordinate columns back with
``pb.sql`` and compares them with ``scan_*`` on the same file in the same
coordinate system.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

import polars_bio as pb
from polars_bio._metadata import get_coordinate_system
from polars_bio.constants import POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED

DATA = Path(__file__).parent / "data" / "io"

# (format, path, register function, scan function, coordinate columns)
CASES = [
    ("vcf", DATA / "vcf" / "vep.vcf", pb.register_vcf, pb.scan_vcf, ["start", "end"]),
    (
        "bcf",
        DATA / "bcf" / "multi_chrom.bcf",
        pb.register_bcf,
        pb.scan_bcf,
        ["start", "end"],
    ),
    (
        "gff",
        DATA / "gff" / "multi_chrom.gff3.gz",
        pb.register_gff,
        pb.scan_gff,
        ["start", "end"],
    ),
    ("gtf", DATA / "gtf" / "test.gtf", pb.register_gtf, pb.scan_gtf, ["start", "end"]),
    ("bed", DATA / "bed" / "test.bed", pb.register_bed, pb.scan_bed, ["start", "end"]),
    (
        "bam",
        DATA / "bam" / "test.bam",
        pb.register_bam,
        pb.scan_bam,
        ["start", "end", "mate_start"],
    ),
    (
        "sam",
        DATA / "sam" / "test.sam",
        pb.register_sam,
        pb.scan_sam,
        ["start", "end", "mate_start"],
    ),
    (
        "cram",
        DATA / "cram" / "test.cram",
        pb.register_cram,
        pb.scan_cram,
        ["start", "end", "mate_start"],
    ),
    (
        "pairs",
        DATA / "pairs" / "test.pairs",
        pb.register_pairs,
        pb.scan_pairs,
        ["pos1", "pos2"],
    ),
]
IDS = [case[0] for case in CASES]


@pytest.fixture
def restore_coordinate_option():
    """The context is a singleton: put the global setting back after each test."""
    previous = pb.get_option(POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED)
    yield
    pb.set_option(
        POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED,
        previous if previous is not None else "false",
    )


def _sorted_rows(df: pl.DataFrame, cols: list[str]) -> list[tuple]:
    return sorted(
        df.select(cols).rows(), key=lambda r: tuple(-1 if v is None else v for v in r)
    )


def _via_sql(fmt, path, register, cols, name, **kwargs) -> list[tuple]:
    register(str(path), name=name, **kwargs)
    quoted = ", ".join(f'"{c}"' for c in cols)
    return _sorted_rows(pb.sql(f"SELECT {quoted} FROM {name}").collect(), cols)


def _via_scan(path, scan, cols, **kwargs) -> list[tuple]:
    return _sorted_rows(scan(str(path), **kwargs).collect(), cols)


def _assert_shifted(one_based: list[tuple], zero_based: list[tuple], cols: list[str]):
    """Guard against a vacuous comparison: the two modes must differ by one."""
    first = cols[0]
    assert len(one_based) == len(zero_based) > 0
    assert [r[0] for r in zero_based if r[0] is not None] == [
        r[0] - 1 for r in one_based if r[0] is not None
    ], f"{first} is not shifted by one between 1-based and 0-based"


@pytest.mark.parametrize("fmt, path, register, scan, cols", CASES, ids=IDS)
def test_register_default_is_one_based(
    fmt, path, register, scan, cols, restore_coordinate_option
):
    pb.set_option(POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED, False)
    name = f"reg536_default_{fmt}"
    got = _via_sql(fmt, path, register, cols, name)
    expected = _via_scan(path, scan, cols, use_zero_based=False)
    assert got == expected
    assert got == _via_scan(path, scan, cols)
    assert get_coordinate_system(name) is False


@pytest.mark.parametrize("fmt, path, register, scan, cols", CASES, ids=IDS)
def test_register_use_zero_based_override(
    fmt, path, register, scan, cols, restore_coordinate_option
):
    pb.set_option(POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED, False)
    zero_name = f"reg536_zero_{fmt}"
    one_name = f"reg536_one_{fmt}"
    zero = _via_sql(fmt, path, register, cols, zero_name, use_zero_based=True)
    one = _via_sql(fmt, path, register, cols, one_name, use_zero_based=False)
    assert zero == _via_scan(path, scan, cols, use_zero_based=True)
    assert one == _via_scan(path, scan, cols, use_zero_based=False)
    _assert_shifted(one, zero, cols)
    assert get_coordinate_system(zero_name) is True
    assert get_coordinate_system(one_name) is False


@pytest.mark.parametrize("fmt, path, register, scan, cols", CASES, ids=IDS)
def test_register_follows_global_setting(
    fmt, path, register, scan, cols, restore_coordinate_option
):
    pb.set_option(POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED, True)
    zero_name = f"reg536_global0_{fmt}"
    zero = _via_sql(fmt, path, register, cols, zero_name)
    assert zero == _via_scan(path, scan, cols, use_zero_based=True)
    assert get_coordinate_system(zero_name) is True

    # An explicit override still wins over the global setting.
    one_name = f"reg536_global1_{fmt}"
    one = _via_sql(fmt, path, register, cols, one_name, use_zero_based=False)
    assert one == _via_scan(path, scan, cols, use_zero_based=False)
    assert get_coordinate_system(one_name) is False
    _assert_shifted(one, zero, cols)


def test_issue_536_reproducer(tmp_path, restore_coordinate_option):
    """The VCF from the issue: POS 100 is (100, 100) 1-based, (99, 100) 0-based."""
    pb.set_option(POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED, False)
    vcf = tmp_path / "toy536.vcf"
    vcf.write_text(
        "##fileformat=VCFv4.2\n##contig=<ID=1,length=1000>\n"
        "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n"
        "1\t100\t.\tA\tG\t50\tPASS\t.\n"
    )
    pb.register_vcf(str(vcf), name="toy536")
    assert pb.sql('SELECT start, "end" FROM toy536').collect().rows() == [(100, 100)]
    pb.register_vcf(str(vcf), name="toy536_zero", use_zero_based=True)
    assert pb.sql('SELECT start, "end" FROM toy536_zero').collect().rows() == [
        (99, 100)
    ]
