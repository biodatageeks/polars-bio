import polars_bio as pb

WRITTEN = ["|0/1/2", "0/1/2", "/0|1", "0|1"]


def test_gt_keeps_explicit_leading_phasing(tmp_path):
    rows = "".join(
        f"chr1\t{10 * (i + 1)}\t.\tA\tG,T\t.\tPASS\t.\tGT\t{gt}\n"
        for i, gt in enumerate(WRITTEN)
    )
    vcf = tmp_path / "leading_phase.vcf"
    vcf.write_text(
        "##fileformat=VCFv4.4\n"
        "##contig=<ID=chr1,length=1000>\n"
        '##FORMAT=<ID=GT,Number=1,Type=String,Description="genotype">\n'
        "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\n" + rows
    )
    got = pb.scan_vcf(str(vcf)).collect()["GT"].to_list()
    # A leading indicator that differs from the implicit one changes the
    # meaning of the GT, so it must be read back as written.
    assert got == WRITTEN
