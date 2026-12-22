"""Block mode of `depth()` must emit contig by contig.

If the dense merge builds the coverage blocks of every contig before it emits
the first batch, the whole output is held in memory on top of the dense depth
arrays, even when the caller consumes it batch by batch.
"""

import json
import subprocess
import sys

import pysam

N_CONTIGS = 400
# Long names make each output row much larger than the dense array of its base.
NAME_PAD = "x" * 60
CONTIG_LEN = 20_000
# Each read covers 10,000 reference bases as "1M1D" x 5,000, so the depth
# alternates 1,0 at every base and every base is its own coverage block.
OPS_PER_READ = 5_000
READ_SPAN = 2 * OPS_PER_READ

CHILD = r"""
import json, resource, sys
import polars as pl
import polars_bio as pb

def peak_mb():
    # Darwin reports bytes, Linux reports KiB. Compare both in MiB.
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss / (2**20 if sys.platform == "darwin" else 1024)

path = sys.argv[1]
before = peak_mb()
# No base has depth 2, so nothing is kept and each batch is dropped after use.
kept = pb.depth(path, use_zero_based=True).filter(pl.col("coverage") > 1).collect()
after = peak_mb()
out = (
    pb.depth(path, use_zero_based=True)
    .filter(pl.col("coverage") == 1)
    .select(
        pl.len().alias("blocks"),
        (pl.col("pos_end") - pl.col("pos_start")).sum().alias("bases"),
        pl.col("contig").n_unique().alias("contigs"),
    )
    .collect()
)
print(json.dumps({"before": before, "after": after, "kept": kept.height, **out.row(0, named=True)}))
"""


def _write_bam(path):
    header = {
        "HD": {"VN": "1.6", "SO": "coordinate"},
        "SQ": [
            {"SN": f"c{i:03}{NAME_PAD}", "LN": CONTIG_LEN} for i in range(N_CONTIGS)
        ],
    }
    seq = "A" * OPS_PER_READ
    qual = pysam.qualitystring_to_array("I" * OPS_PER_READ)
    cigar = [(0, 1), (2, 1)] * OPS_PER_READ
    with pysam.AlignmentFile(str(path), "wb", header=header) as out:
        for tid in range(N_CONTIGS):
            for start in range(0, CONTIG_LEN, READ_SPAN):
                a = pysam.AlignedSegment()
                a.query_name = f"r{tid}_{start}"
                a.flag = 0
                a.reference_id = tid
                a.reference_start = start
                a.mapping_quality = 60
                a.cigartuples = cigar
                a.query_sequence = seq
                a.query_qualities = qual
                out.write(a)


def test_block_mode_peak_memory_does_not_hold_all_output(tmp_path):
    bam = tmp_path / "alternating.bam"
    _write_bam(bam)

    result = subprocess.run(
        [sys.executable, "-c", CHILD, str(bam)],
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert result.returncode == 0, result.stderr
    stats = json.loads(result.stdout.strip().splitlines()[-1])

    total_bases = N_CONTIGS * CONTIG_LEN
    assert stats["kept"] == 0
    assert stats["contigs"] == N_CONTIGS
    assert stats["blocks"] == total_bases // 2
    assert stats["bases"] == total_bases // 2

    # The dense arrays (4 bytes per base) are held until the input is read.
    # Every output row also holds its contig name, so the coverage-1 rows alone
    # hold `names_mb`; streaming contig by contig keeps one contig's share.
    dense_mb = total_bases * 4 / 2**20
    names_mb = stats["blocks"] * len(f"c000{NAME_PAD}") / 2**20
    grown_mb = stats["after"] - stats["before"]
    assert grown_mb < dense_mb + names_mb, (
        f"peak memory grew by {grown_mb:.0f} MB while streaming, more than the "
        f"dense arrays ({dense_mb:.0f} MB) and the names of half the output rows "
        f"({names_mb:.0f} MB)"
    )
