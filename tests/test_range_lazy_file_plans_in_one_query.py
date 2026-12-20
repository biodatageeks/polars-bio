"""
Two lazy range-operation plans over files, executed by Polars in one query,
must not share their input tables. Before the fix, both plans registered
their files as the fixed `s1`/`s2`, so one plan could read the other's files.
"""

import json
import subprocess
import sys

CHILD = r"""
import json
import sys
import polars as pl
import polars_bio as pb

COLS = ["chrom", "start", "end"]
tmp = sys.argv[1]

pl.DataFrame({"chrom": ["chr1", "chr1"], "start": [10, 100], "end": [50, 200]}).write_parquet(f"{tmp}/a0.parquet")
pl.DataFrame({"chrom": ["chr1", "chr1"], "start": [11, 100], "end": [51, 200]}).write_parquet(f"{tmp}/a1.parquet")
pl.DataFrame({"chrom": ["chr1"], "start": [40], "end": [60]}).write_parquet(f"{tmp}/b0.parquet")
pl.DataFrame({"chrom": ["chr1"], "start": [45], "end": [70]}).write_parquet(f"{tmp}/b1.parquet")


def overlap_plan(i):
    return pb.overlap(
        f"{tmp}/a{i}.parquet",
        f"{tmp}/b{i}.parquet",
        cols1=COLS,
        cols2=COLS,
        output_type="polars.LazyFrame",
    )


def rows(df):
    return sorted(map(tuple, df.rows()))


errors = []
results = []
for _ in range(30):
    try:
        r1, r2 = pl.collect_all([overlap_plan(0), overlap_plan(1)])
        results.append([rows(r1), rows(r2)])
    except BaseException as e:
        errors.append(f"{type(e).__name__}: {e}"[-300:])
print("RESULT " + json.dumps({"errors": errors, "results": results}), flush=True)
"""

# [10, 50) overlaps [40, 60) and [11, 51) overlaps [45, 70); [100, 200) overlaps neither.
EXPECTED_0 = [["chr1", 10, 50, "chr1", 40, 60]]
EXPECTED_1 = [["chr1", 11, 51, "chr1", 45, 70]]


def test_two_lazy_overlap_file_plans_in_one_query(tmp_path):
    proc = subprocess.run(
        [sys.executable, "-c", CHILD, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=600,
    )
    lines = [line for line in proc.stdout.splitlines() if line.startswith("RESULT ")]
    assert lines, (
        f"child exited with {proc.returncode} without a result:\n"
        f"{proc.stdout[-2000:]}\n{proc.stderr[-2000:]}"
    )
    res = json.loads(lines[-1][len("RESULT ") :])
    assert res["errors"] == []
    assert len(res["results"]) == 30
    for r1, r2 in res["results"]:
        assert r1 == EXPECTED_0
        assert r2 == EXPECTED_1
