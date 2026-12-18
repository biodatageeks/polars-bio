"""1-based dense depth keeps the last block of a contig covered to its end."""

import polars as pl
import pysam

import polars_bio as pb

CONTIGS = {"chr1": 100, "chrX": 50, "chrY": 40}
# (contig index, 0-based start, length); chrX and chrY are covered to the last base
READS = [(0, 10, 20), (1, 29, 11), (1, 39, 11), (2, 0, 40)]


def _write_bam(path):
    header = {
        "HD": {"VN": "1.6", "SO": "coordinate"},
        "SQ": [{"SN": n, "LN": l} for n, l in CONTIGS.items()],
    }
    with pysam.AlignmentFile(str(path), "wb", header=header) as out:
        for i, (ref, start, n) in enumerate(READS):
            a = pysam.AlignedSegment(out.header)
            a.query_name = f"r{i}"
            a.reference_id = ref
            a.reference_start = start
            a.cigarstring = f"{n}M"
            a.query_sequence = "A" * n
            a.mapping_quality = 60
            a.query_qualities = pysam.qualitystring_to_array("I" * n)
            out.write(a)
    pysam.index(str(path))


def _rows(df):
    df = df.sort(["contig", "pos_start"])
    return list(
        zip(
            df["contig"].to_list(),
            df["pos_start"].to_list(),
            df["pos_end"].to_list(),
            df["coverage"].to_list(),
        )
    )


EXPECTED = [
    ("chr1", 11, 30, 1),
    ("chrX", 30, 39, 1),
    ("chrX", 40, 40, 2),
    ("chrX", 41, 50, 1),
    ("chrY", 1, 40, 1),
]


def test_dense_one_based_keeps_block_at_contig_end(tmp_path):
    bam = tmp_path / "ends.bam"
    _write_bam(bam)
    assert _rows(pb.depth(str(bam)).collect()) == EXPECTED
    assert _rows(pb.depth(str(bam), binary_cigar=False).collect()) == EXPECTED
    assert _rows(pb.depth(str(bam), dense_mode="disable").collect()) == EXPECTED


def test_per_base_one_based_stops_at_contig_end(tmp_path):
    bam = tmp_path / "ends.bam"
    _write_bam(bam)
    df = pb.depth(str(bam), per_base=True).collect()
    summary = (
        df.group_by("contig")
        .agg(
            pl.len().alias("n"),
            pl.col("pos").min().alias("first"),
            pl.col("pos").max().alias("last"),
        )
        .sort("contig")
    )
    assert summary.rows() == [
        ("chr1", 100, 1, 100),
        ("chrX", 50, 1, 50),
        ("chrY", 40, 1, 40),
    ]
