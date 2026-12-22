import threading

import polars_bio as pb

VCF = (
    "##fileformat=VCFv4.2\n"
    "##contig=<ID=1,length=1000>\n"
    "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n"
    "1\t100\t.\tA\tG\t50\tPASS\t.\n"
)


def test_register_vcf_capitalized_name_concurrent_with_scan_vcf(tmp_path):
    path = str(tmp_path / "mixed_case_name.vcf")
    with open(path, "w") as f:
        f.write(VCF)
    n_threads = 8
    rounds = 15
    done = []
    errors = []
    lock = threading.Lock()

    for _ in range(rounds):
        barrier = threading.Barrier(n_threads)

        def work(i):
            try:
                barrier.wait()
                # DataFusion lowercases the explicit name, so both register
                # the same table as the name derived from the file.
                if i % 2:
                    pb.register_vcf(path, name="Mixed_Case_Name")
                else:
                    pb.scan_vcf(path)
                with lock:
                    done.append(i)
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
    assert len(done) == n_threads * rounds
    out = pb.sql("SELECT chrom, ref, alt FROM mixed_case_name").collect()
    assert out.to_dicts() == [{"chrom": "1", "ref": "A", "alt": "G"}]
