"""
A lazy range operation registers its inputs under names of its own and drops
them once it is done. Those names must not be ones that the user registered in
the shared session, or the range operation drops the user's table. A table
that the user registers later under a name that an execution has released must
survive the next executions as well.
"""

import json
import subprocess
import sys

CHILD = r"""
import json
import polars as pl
import polars_bio as pb

COLS = ["chrom", "start", "end"]

user = pl.DataFrame({"chrom": ["chr2"], "start": [1], "end": [5]})
other = pl.DataFrame({"chrom": ["chr2"], "start": [3], "end": [9]})
# In a fresh process, these are the names of the first lazy range execution.
pb.from_polars("s1_0", user)
pb.from_polars("s2_0", other)

errors = []
frame_result = None
try:
    a = pl.DataFrame({"chrom": ["chr1"], "start": [10], "end": [50]})
    b = pl.DataFrame({"chrom": ["chr1"], "start": [40], "end": [60]})
    frame_result = sorted(
        map(
            tuple,
            pb.overlap(
                a, b, cols1=COLS, cols2=COLS, output_type="polars.LazyFrame"
            )
            .collect()
            .rows(),
        )
    )
except BaseException as e:
    errors.append(f"frame: {type(e).__name__}: {e}"[-300:])

# The first execution used `s1_1`/`s2_1` and has released them. Tables that
# the user registers under these names afterwards must survive later executions.
pb.from_polars("s1_1", user)
pb.from_polars("s2_1", other)

# Two plans in one query also run two range executions at the same time.
pairs = []
for _ in range(10):
    try:
        p1 = pb.overlap(a, b, cols1=COLS, cols2=COLS, output_type="polars.LazyFrame")
        p2 = pb.overlap(b, a, cols1=COLS, cols2=COLS, output_type="polars.LazyFrame")
        r1, r2 = pl.collect_all([p1, p2])
        pairs.append([sorted(map(tuple, r1.rows())), sorted(map(tuple, r2.rows()))])
    except BaseException as e:
        errors.append(f"collect_all: {type(e).__name__}: {e}"[-300:])

user_rows = {}
for name in ("s1_0", "s2_0", "s1_1", "s2_1"):
    try:
        user_rows[name] = sorted(
            map(tuple, pb.sql(f"SELECT chrom, start, \"end\" FROM {name}").collect().rows())
        )
    except BaseException as e:
        errors.append(f"{name}: {type(e).__name__}: {e}"[-300:])

print("RESULT " + json.dumps({"errors": errors, "frame": frame_result,
                              "pairs": pairs, "user": user_rows}), flush=True)
"""


def _run_child():
    proc = subprocess.run(
        [sys.executable, "-c", CHILD], capture_output=True, text=True, timeout=600
    )
    lines = [line for line in proc.stdout.splitlines() if line.startswith("RESULT ")]
    assert lines, (
        f"child exited with {proc.returncode} without a result:\n"
        f"{proc.stdout[-2000:]}\n{proc.stderr[-2000:]}"
    )
    return json.loads(lines[-1][len("RESULT ") :])


def test_lazy_range_operation_keeps_user_tables():
    res = _run_child()
    assert res["errors"] == []
    assert res["frame"] == [["chr1", 10, 50, "chr1", 40, 60]]
    assert (
        res["pairs"]
        == [[[["chr1", 10, 50, "chr1", 40, 60]], [["chr1", 40, 60, "chr1", 10, 50]]]]
        * 10
    )
    # The user's tables still hold their own rows.
    assert res["user"] == {
        "s1_0": [["chr2", 1, 5]],
        "s2_0": [["chr2", 3, 9]],
        "s1_1": [["chr2", 1, 5]],
        "s2_1": [["chr2", 3, 9]],
    }
