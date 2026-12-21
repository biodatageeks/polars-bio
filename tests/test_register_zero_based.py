"""register_* must honour the global coordinate system like scan_* (issue #536)."""

import pytest

import polars_bio as pb

DATA = "tests/data/io"
CASES = [
    ("vcf", pb.register_vcf, pb.scan_vcf, f"{DATA}/vcf/vep.vcf.gz"),
    ("bcf", pb.register_bcf, pb.scan_bcf, f"{DATA}/bcf/multi_chrom.bcf"),
    ("gff", pb.register_gff, pb.scan_gff, f"{DATA}/gff/multi_chrom.gff3.gz"),
    ("gtf", pb.register_gtf, pb.scan_gtf, f"{DATA}/gtf/test.gtf"),
    ("bed", pb.register_bed, pb.scan_bed, f"{DATA}/bed/test.bed"),
    ("bam", pb.register_bam, pb.scan_bam, f"{DATA}/bam/test.bam"),
    ("sam", pb.register_sam, pb.scan_sam, f"{DATA}/sam/test.sam"),
    ("cram", pb.register_cram, pb.scan_cram, f"{DATA}/cram/test.cram"),
    ("pairs", pb.register_pairs, pb.scan_pairs, f"{DATA}/pairs/test.pairs"),
]


@pytest.fixture(autouse=True)
def _restore_global():
    yield
    pb.set_option(pb.POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED, False)


def _column(fmt):
    return "pos1" if fmt == "pairs" else "start"


def _starts(lf, column):
    return lf.select(column).collect().to_series().head(20).to_list()


@pytest.mark.parametrize("fmt,register,scan,path", CASES, ids=[c[0] for c in CASES])
@pytest.mark.parametrize("global_zero_based", [False, True])
def test_register_follows_global_setting(fmt, register, scan, path, global_zero_based):
    pb.set_option(pb.POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED, global_zero_based)
    name = f"t536_{fmt}_{global_zero_based}"
    register(path, name)
    column = _column(fmt)
    assert _starts(pb.sql(f"SELECT {column} FROM {name}"), column) == _starts(
        scan(path), column
    )


@pytest.mark.parametrize("fmt,register,scan,path", CASES, ids=[c[0] for c in CASES])
def test_register_explicit_use_zero_based(fmt, register, scan, path):
    pb.set_option(pb.POLARS_BIO_COORDINATE_SYSTEM_ZERO_BASED, False)
    register(path, f"t536x_{fmt}", use_zero_based=True)
    column = _column(fmt)
    assert _starts(pb.sql(f"SELECT {column} FROM t536x_{fmt}"), column) == _starts(
        scan(path, use_zero_based=True), column
    )
