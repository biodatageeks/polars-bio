"""
A lazy range execution takes its input tables out of the shared session when it
ends. A table that the user registers afterwards under one of those names must
survive the next range execution.
"""

import json
import subprocess
import sys

CHILD = r"""
import json
import polars as pl
import polars_bio as pb

COLS = ["chrom", "start", "end"]
a = pl.DataFrame({"chrom": ["chr1"], "start": [10], "end": [50]})
b = pl.DataFrame({"chrom": ["chr1"], "start": [40], "end": [60]})

def run_overlap():
    return sorted(
        map(
            tuple,
            pb.overlap(a, b, cols1=COLS, cols2=COLS, output_type="polars.LazyFrame")
            .collect()
            .rows(),
        )
    )

errors = []
results = []
user_rows = {}
try:
    # In a fresh process, the first lazy range execution uses `s1_0`/`s2_0`.
    results.append(run_overlap())
    pb.from_polars("s1_0", pl.DataFrame({"chrom": ["chr2"], "start": [1], "end": [5]}))
    pb.from_polars("s2_0", pl.DataFrame({"chrom": ["chr2"], "start": [3], "end": [9]}))
    results.append(run_overlap())
    results.append(run_overlap())
except BaseException as e:
    errors.append(f"overlap: {type(e).__name__}: {e}"[-300:])

for name in ("s1_0", "s2_0"):
    try:
        user_rows[name] = sorted(
            map(tuple, pb.sql(f"SELECT chrom, start, \"end\" FROM {name}").collect().rows())
        )
    except BaseException as e:
        errors.append(f"{name}: {type(e).__name__}: {e}"[-300:])

print("RESULT " + json.dumps({"errors": errors, "results": results,
                              "user": user_rows}), flush=True)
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


def test_lazy_range_cleanup_keeps_tables_registered_later():
    res = _run_child()
    assert res["errors"] == []
    assert res["results"] == [[["chr1", 10, 50, "chr1", 40, 60]]] * 3
    assert res["user"] == {
        "s1_0": [["chr2", 1, 5]],
        "s2_0": [["chr2", 3, 9]],
    }
