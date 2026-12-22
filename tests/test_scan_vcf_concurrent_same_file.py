import threading

import polars_bio as pb

VCF = (
    "##fileformat=VCFv4.2\n"
    "##contig=<ID=1,length=1000>\n"
    "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n"
    "1\t100\t.\tA\tG\t50\tPASS\t.\n"
)


def test_concurrent_scan_vcf_of_one_file(tmp_path):
    path = tmp_path / "concurrent_stem.vcf"
    path.write_text(VCF)
    n_threads = 8
    rounds = 15
    frames = []
    errors = []
    lock = threading.Lock()

    for _ in range(rounds):
        barrier = threading.Barrier(n_threads)

        def work():
            try:
                barrier.wait()
                lf = pb.scan_vcf(str(path))
                with lock:
                    frames.append(lf)
            # A Rust panic surfaces as PanicException, a BaseException.
            except BaseException as e:
                with lock:
                    errors.append(f"{type(e).__name__}: {e}")

        threads = [threading.Thread(target=work) for _ in range(n_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    assert errors == []
    assert len(frames) == n_threads * rounds
    df = frames[-1].collect()
    assert df.select("chrom", "start", "ref", "alt").to_dicts() == [
        {"chrom": "1", "start": 100, "ref": "A", "alt": "G"}
    ]
    # The table named after the file is still there for SQL.
    out = pb.sql("SELECT chrom, ref FROM concurrent_stem").collect()
    assert out.to_dicts() == [{"chrom": "1", "ref": "A"}]
