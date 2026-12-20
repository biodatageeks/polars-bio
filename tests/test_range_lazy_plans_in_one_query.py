"""
Two lazy range-operation plans executed by Polars in one query must not share
their input tables. Before the fix, every plan registered its inputs as the
fixed `s1`/`s2`, so `pl.collect_all` or a join of two plans failed with
"Arrow C Stream already consumed", "No table named 's1'" or
"The table s1 already exists".
"""

import json
import subprocess
import sys

CHILD = r"""
import json
import polars as pl
import polars_bio as pb

COLS = ["chrom", "start", "end"]


def overlap_plan(shift):
    a = pl.LazyFrame(
        {"chrom": ["chr1", "chr1"], "start": [10 + shift, 100], "end": [50 + shift, 200]}
    )
    b = pl.LazyFrame({"chrom": ["chr1"], "start": [40], "end": [60]})
    return pb.overlap(a, b, cols1=COLS, cols2=COLS, output_type="polars.LazyFrame")


def rows(df):
    return sorted(map(tuple, df.rows()))


def range_tables():
    names = pb.sql("SELECT table_name FROM information_schema.tables").collect()
    return sorted(
        n for n in names["table_name"].to_list() if n.startswith(("s1_", "s2_"))
    )


errors = []
results = []
for _ in range(30):
    for variant in ("collect_all", "join"):
        p1, p2 = overlap_plan(0), overlap_plan(1)
        try:
            if variant == "collect_all":
                r1, r2 = pl.collect_all([p1, p2])
                results.append([variant, rows(r1), rows(r2)])
            else:
                cols = p1.collect_schema().names()
                joined = p1.join(p2, on=cols, how="inner").collect()
                results.append([variant, rows(joined)])
        except BaseException as e:
            errors.append(f"{variant}: {type(e).__name__}: {e}"[-300:])
print("RESULT " + json.dumps({"errors": errors, "results": results,
                              "tables": range_tables()}), flush=True)
"""

# The intervals [10, 50) and [11, 51) overlap [40, 60); [100, 200) does not.
EXPECTED_0 = [["chr1", 10, 50, "chr1", 40, 60]]
EXPECTED_1 = [["chr1", 11, 51, "chr1", 40, 60]]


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


def test_two_lazy_overlap_plans_in_one_query():
    res = _run_child()
    assert res["errors"] == []
    for result in res["results"]:
        if result[0] == "collect_all":
            assert result[1] == EXPECTED_0
            assert result[2] == EXPECTED_1
        else:
            # The two plans share no row, so the inner join on all columns is empty.
            assert result[1] == []
    assert len(res["results"]) == 60
    # The input tables of an execution are dropped at the next one, so only
    # those of the last query (two executions) are left.
    assert len(res["tables"]) <= 4
