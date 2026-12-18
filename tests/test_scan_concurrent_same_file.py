import subprocess
import sys
import textwrap

# Runs in a child process: before the fix the race raised a PanicException
# from Rust, and could also bring the interpreter down.
CHILD = textwrap.dedent(
    r"""
    import os, sys, tempfile, threading
    import polars_bio as pb

    d = tempfile.mkdtemp()
    vcf = os.path.join(d, "toy.vcf")
    with open(vcf, "w") as f:
        f.write(
            "##fileformat=VCFv4.2\n##contig=<ID=1,length=1000>\n"
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n"
            "1\t100\t.\tA\tG\t50\tPASS\t.\n"
        )

    errors = []
    frames = []
    lock = threading.Lock()
    n = 8
    for _ in range(15):
        barrier = threading.Barrier(n)

        def work():
            try:
                barrier.wait()
                lf = pb.scan_vcf(vcf)
                with lock:
                    frames.append(lf)
            except BaseException as e:
                with lock:
                    errors.append(f"{type(e).__name__}: {e}")

        ts = [threading.Thread(target=work) for _ in range(n)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()

    for e in errors[:5]:
        print("ERROR " + e.splitlines()[0] if e else "ERROR")
    print(f"FRAMES {len(frames)}")
    df = frames[0].collect()
    print(f"ROW {df['chrom'][0]} {df['start'][0]} {df['ref'][0]} {df['alt'][0]}")
    sys.stdout.flush()
    """
)


def test_scan_vcf_of_one_file_from_threads():
    p = subprocess.run(
        [sys.executable, "-c", CHILD], capture_output=True, text=True, timeout=300
    )
    lines = p.stdout.splitlines()
    errors = [l for l in lines if l.startswith("ERROR")]
    assert errors == [], errors
    assert "FRAMES 120" in lines, p.stdout + p.stderr[-2000:]
    assert "ROW 1 100 A G" in lines, p.stdout + p.stderr[-2000:]
    assert p.returncode == 0, p.stderr[-2000:]
