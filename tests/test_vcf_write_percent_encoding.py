"""sink_vcf keeps percent-encoded INFO and FORMAT values (#493)."""

import polars as pl
import pytest

import polars_bio as pb

INFO = "CLNDN=a%3Bb,c%2Cd;GENEINFO=X%3DY;P=50%25"
HEADER = (
    "##fileformat=VCFv4.3\n"
    "##contig=<ID=chr1,length=248956422>\n"
    '##INFO=<ID=CLNDN,Number=.,Type=String,Description="Disease names">\n'
    '##INFO=<ID=GENEINFO,Number=1,Type=String,Description="Gene">\n'
    '##INFO=<ID=P,Number=1,Type=String,Description="Percentage">\n'
    '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">\n'
    '##FORMAT=<ID=NOTE,Number=1,Type=String,Description="Note">\n'
)


def _source(tmp_path, samples):
    """A VCF with one record and the given sample values."""
    names = [f"S{i}" for i in range(1, len(samples) + 1)]
    columns = "#CHROM POS ID REF ALT QUAL FILTER INFO FORMAT".split() + names
    record = ["chr1", "100", ".", "A", "G", "50", "PASS", INFO, "GT:NOTE", *samples]
    src = tmp_path / "in.vcf"
    src.write_text(HEADER + "\t".join(columns) + "\n" + "\t".join(record) + "\n")
    return src


def _sink(lf, tmp_path):
    """The fields of the only record that sink_vcf writes."""
    out = tmp_path / "out.vcf"
    pb.sink_vcf(lf, str(out))
    records = [l for l in out.read_text().splitlines() if not l.startswith("#")]
    assert len(records) == 1
    return records[0].split("\t")


def test_info_values_are_decoded_when_read(tmp_path):
    df = pb.scan_vcf(str(_source(tmp_path, ["0/1:x%3Ay"]))).collect()
    assert df["CLNDN"].to_list() == [["a;b", "c,d"]]
    assert df["GENEINFO"].to_list() == ["X=Y"]
    assert df["P"].to_list() == ["50%"]


# One sample gives a column per FORMAT key, several give a nested `genotypes`
# column; the writer has a path for each.
@pytest.mark.parametrize(
    "samples", [["0/1:x%3Ay"], ["0/1:x%3Ay", "1/1:50%25"]], ids=["one", "several"]
)
def test_encoded_values_are_written_back_byte_for_byte(tmp_path, samples):
    record = _sink(pb.scan_vcf(str(_source(tmp_path, samples))), tmp_path)
    assert record[7] == INFO
    assert record[8] == "GT:NOTE"
    assert record[9:] == samples


def test_reserved_characters_of_a_new_value_are_encoded(tmp_path):
    lf = pb.scan_vcf(str(_source(tmp_path, ["0/1:x%3Ay"])))
    lf = lf.with_columns(pl.lit("K;L=M").alias("GENEINFO"), pl.lit("p:q").alias("NOTE"))
    record = _sink(lf, tmp_path)
    assert record[7] == "CLNDN=a%3Bb,c%2Cd;GENEINFO=K%3BL%3DM;P=50%25"
    assert record[9] == "0/1:p%3Aq"


def test_a_string_column_with_number_dot_is_written_verbatim(tmp_path):
    # An annotator such as vepyr builds the whole CSQ value itself: the commas
    # separate the entries, and the escapes in it are already final.
    csq = "G|missense|p.A1%3D|x%3By,G|intron||50%25"
    lf = pb.scan_vcf(str(_source(tmp_path, ["0/1:x%3Ay"])))
    header = dict(pb.get_metadata(lf)["header"])
    header["info_fields"] = {
        **header["info_fields"],
        "CSQ": {"number": ".", "type": "String", "description": "Consequences"},
    }
    lf = lf.with_columns(pl.lit(csq).alias("CSQ"))
    pb.set_source_metadata(lf, format="vcf", path="", header=header)
    assert _sink(lf, tmp_path)[7] == f"{INFO};CSQ={csq}"
