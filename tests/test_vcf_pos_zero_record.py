import gzip

import pytest

import polars_bio as pb

VCF_TEXT = (
    "##fileformat=VCFv4.5\n"
    "##contig=<ID=chr1,length=1000>\n"
    "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n"
    "chr1\t0\t.\t{ref}\tG\t.\tPASS\t.\n"
    "chr1\t10\t.\tA\tG\t.\tPASS\t.\n"
)


def test_pos_zero_in_plain_gzip_raises_an_error_not_a_panic(tmp_path):
    path = tmp_path / "pos0.vcf.gz"
    # plain gzip, not BGZF
    path.write_bytes(gzip.compress(VCF_TEXT.format(ref="N").encode()))
    # A Rust panic arrives as `PanicException`, a `BaseException`, which
    # `pytest.raises(Exception)` does not catch.
    with pytest.raises(Exception, match="POS 0"):
        pb.scan_vcf(str(path), use_zero_based=False).collect()


def test_pos_zero_snv_end_uses_virtual_start(tmp_path):
    path = tmp_path / "pos0.vcf"
    path.write_text(VCF_TEXT.format(ref="A"))
    df = pb.scan_vcf(str(path), use_zero_based=False).select("end").collect()
    # noodles gives a record at POS 0 a virtual start of 1.
    assert df["end"].to_list() == [1, 10]
