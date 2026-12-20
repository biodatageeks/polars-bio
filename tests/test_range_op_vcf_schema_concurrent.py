import threading

import polars_bio as pb
from polars_bio.context import ctx
from polars_bio.range_op_io import _get_schema

VCF = (
    "##fileformat=VCFv4.2\n"
    "##contig=<ID=1,length=1000>\n"
    "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n"
    "1\t100\t.\tA\tG\t50\tPASS\t.\n"
)


def test_range_op_vcf_schema_with_concurrent_scans(tmp_path):
    path = str(tmp_path / "range_op_stem.vcf")
    with open(path, "w") as f:
        f.write(VCF)
    n_threads = 8
    rounds = 15
    results = []
    errors = []
    lock = threading.Lock()

    for _ in range(rounds):
        barrier = threading.Barrier(n_threads)

        def work(i):
            try:
                barrier.wait()
                # overlap() and the other range ops get the schema of a VCF
                # path here.
                if i % 2:
                    res = _get_schema(path, ctx, None, None)
                else:
                    res = pb.scan_vcf(path)
                with lock:
                    results.append(res)
            # A Rust panic surfaces as PanicException, a BaseException.
            except BaseException as e:
                with lock:
                    errors.append(f"{type(e).__name__}: {e}")

        threads = [
            threading.Thread(target=work, args=(i,)) for i in range(n_threads)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    assert errors == []
    assert len(results) == n_threads * rounds
    schema = _get_schema(path, ctx, None, None)
    assert schema.names()[:4] == ["chrom", "start", "end", "id"]
    assert schema == pb.scan_vcf(path).collect_schema()
