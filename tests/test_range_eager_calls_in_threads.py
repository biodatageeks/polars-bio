"""
Eager range operations (`output_type="polars.DataFrame"`/`"pandas.DataFrame"`)
run in several threads at once must not share their input tables. Before the
fix, every call registered its inputs as the fixed `s1`/`s2` and the providers
resolved those names only when the result was collected, so one call could
read the inputs of another, or fail with "No table named 's1'" or
"The table s1 already exists".
"""

import json
import subprocess
import sys

CHILD = r"""
import json
import sys
from concurrent.futures import ThreadPoolExecutor

import polars as pl
import polars_bio as pb

COLS = ["chrom", "start", "end"]
kind, tmp = sys.argv[1], sys.argv[2]


def inputs(shift, output_type):
    a = pl.DataFrame(
        {"chrom": ["chr1", "chr1"], "start": [10 + shift, 100], "end": [50 + shift, 200]}
    )
    b = pl.DataFrame({"chrom": ["chr1"], "start": [40], "end": [60]})
    if kind == "files":
        # One pair of files per thread: no thread reads a file being written.
        tag = f"{shift}_{output_type.split('.')[0]}"
        a_path, b_path = f"{tmp}/a{tag}.parquet", f"{tmp}/b{tag}.parquet"
        a.write_parquet(a_path)
        b.write_parquet(b_path)
        return a_path, b_path
    return a, b


def overlap(shift, output_type):
    a, b = inputs(shift, output_type)
    for _ in range(25):
        df = pb.overlap(a, b, cols1=COLS, cols2=COLS, output_type=output_type)
        if output_type == "pandas.DataFrame":
            df = pl.from_pandas(df)
        yield [shift, sorted(map(tuple, df.rows()))]


def work(job):
    shift, output_type = job
    try:
        return list(overlap(shift, output_type))
    except BaseException as e:
        return [["error", f"{type(e).__name__}: {e}"[-300:]]]


jobs = [(s, t) for s in range(4) for t in ("polars.DataFrame", "pandas.DataFrame")]
with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
    results = [r for rs in pool.map(work, jobs) for r in rs]
names = pb.sql("SELECT table_name FROM information_schema.tables").collect()
tables = [n for n in names["table_name"].to_list() if n.startswith(("s1_", "s2_"))]
print("RESULT " + json.dumps({"results": results, "tables": tables}), flush=True)
"""


def _run_child(kind, tmp_path):
    proc = subprocess.run(
        [sys.executable, "-c", CHILD, kind, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=600,
    )
    lines = [line for line in proc.stdout.splitlines() if line.startswith("RESULT ")]
    assert lines, (
        f"child exited with {proc.returncode} without a result:\n"
        f"{proc.stdout[-2000:]}\n{proc.stderr[-2000:]}"
    )
    return json.loads(lines[-1][len("RESULT ") :])


def _check(res):
    errors = [r[1] for r in res["results"] if r[0] == "error"]
    assert errors == []
    assert len(res["results"]) == 200
    for shift, rows in res["results"]:
        # [10 + shift, 50 + shift) overlaps [40, 60); [100, 200) does not.
        assert rows == [["chr1", 10 + shift, 50 + shift, "chr1", 40, 60]]
    # Each call takes its input tables out of the session when it ends.
    assert res["tables"] == []


def test_eager_overlaps_of_frames_in_threads(tmp_path):
    _check(_run_child("frames", tmp_path))


def test_eager_overlaps_of_files_in_threads(tmp_path):
    _check(_run_child("files", tmp_path))
