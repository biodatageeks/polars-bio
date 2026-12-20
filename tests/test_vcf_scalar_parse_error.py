"""A scalar INFO/FORMAT value that fails to parse must name its key, and must
not fail the scan when its key is not read."""

import subprocess
import sys

import polars_bio as pb

HEADER = """##fileformat=VCFv4.3
##contig=<ID=chr1,length=1000>
##INFO=<ID=DP,Number=1,Type=Integer,Description="depth">
##INFO=<ID=END,Number=1,Type=Integer,Description="end">
##FORMAT=<ID=GT,Number=1,Type=String,Description="genotype">
##FORMAT=<ID=GQ,Number=1,Type=Integer,Description="genotype quality">
#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1
"""


def _write(path, info, fmt, sample):
    path.write_text(HEADER + f"chr1\t10\t.\tA\tG\t.\tPASS\t{info}\t{fmt}\t{sample}\n")
    return str(path)


_SCAN_IN_CHILD = """
import sys
import polars_bio as pb
try:
    pb.scan_vcf(sys.argv[1]).collect()
except Exception as e:
    print("ERROR:", e)
else:
    print("LOADED")
"""


def _scan_error(path):
    # The scan runs in a child process, so that a crash or a hang is reported
    # as a wrong output instead of taking the test run down.
    result = subprocess.run(
        [sys.executable, "-c", _SCAN_IN_CHILD, path],
        capture_output=True,
        text=True,
        timeout=300,
    )
    return result.stdout, result.stderr[-2000:]


def test_bad_selected_scalar_values_name_their_key(tmp_path):
    path = _write(tmp_path / "format.vcf", "DP=7", "GT:GQ", "0/1:30.5")
    output, stderr = _scan_error(path)
    assert "ERROR:" in output, stderr
    assert "Error reading FORMAT field 'GQ'" in output, output + stderr

    path = _write(tmp_path / "info.vcf", "DP=7;END=10.5", "GT", "0/1")
    output, stderr = _scan_error(path)
    assert "ERROR:" in output, stderr
    assert "Error reading INFO field 'END'" in output, output + stderr


def test_bad_unselected_scalar_values_do_not_fail_the_scan(tmp_path):
    path = _write(tmp_path / "format.vcf", "DP=7", "GT:GQ", "0/1:30.5")
    df = pb.scan_vcf(path, format_fields=["GT"]).collect()
    assert df.height == 1
    assert df["GT"].to_list() == ["0/1"]

    path = _write(tmp_path / "info.vcf", "DP=7;END=10.5", "GT", "0/1")
    df = pb.scan_vcf(path, info_fields=["DP"]).collect()
    assert df.height == 1
    assert df["DP"].to_list() == [7]
