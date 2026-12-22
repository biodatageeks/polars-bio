import polars_bio as pb

INDEL = '##GATKCommandLine=<ID=ApplyVQSR,CommandLine="ApplyVQSR --mode INDEL">\n'
SNP = '##GATKCommandLine=<ID=ApplyVQSR,CommandLine="ApplyVQSR --mode SNP">\n'


def _write_vcf(path, version):
    path.write_text(
        f"##fileformat=VCFv{version}\n##contig=<ID=chr1,length=1000>\n{INDEL}{SNP}"
        "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n"
        "chr1\t10\t.\tA\tG\t.\tPASS\t.\n"
        "chr1\t20\t.\tC\tT\t.\tPASS\t.\n"
    )
    return str(path)


def test_vcf42_with_repeated_gatk_command_line_id_loads(tmp_path):
    path = _write_vcf(tmp_path / "dup42.vcf", "4.2")
    df = pb.scan_vcf(path, use_zero_based=False).collect()
    assert df["chrom"].to_list() == ["chr1", "chr1"]
    assert df["start"].to_list() == [10, 20]
    assert df["ref"].to_list() == ["A", "C"]
    assert df["alt"].to_list() == ["G", "T"]


def test_vcf43_with_repeated_gatk_command_line_id_names_the_id(tmp_path):
    path = _write_vcf(tmp_path / "dup43.vcf", "4.3")
    try:
        pb.scan_vcf(path).collect()
    except Exception as e:
        message = str(e)
    else:
        raise AssertionError("VCFv4.3 requires unique IDs within a key")
    assert "GATKCommandLine" in message and "ApplyVQSR" in message, message
