import polars as pl
import pytest

import polars_bio as pb
from tests._expected import DATA_DIR


def test_gff_lazy_vs_eager_projection_pushdown():
    path = f"{DATA_DIR}/io/gff/gencode.v38.annotation.gff3.bgz"

    # Lazy with projection pushdown
    lf = pb.scan_gff(path, attr_fields=["ID"], projection_pushdown=True).select(
        ["chrom", "start", "end", "type", "source", "ID"]
    )

    # Intentionally keep a second reference (no-op, mirrors the request)
    lf2 = lf
    out_lazy = lf2.collect()

    # Eager read, then select the same columns
    df_eager_full = pb.read_gff(path, attr_fields=["ID"])
    out_eager = df_eager_full.select(["chrom", "start", "end", "type", "source", "ID"])

    # Sort for stable comparison (avoid incidental ordering differences)
    sort_cols = ["chrom", "start", "end", "type", "source", "ID"]
    out_lazy_sorted = out_lazy.sort(by=sort_cols)
    out_eager_sorted = out_eager.sort(by=sort_cols)

    assert out_lazy_sorted.equals(out_eager_sorted)


def test_gff_attr_fields_lazy_vs_eager():
    """Test that attr_fields parameter produces identical results for lazy and eager evaluation."""
    path = f"{DATA_DIR}/io/gff/gencode.v38.annotation.gff3.bgz"
    columns = ["chrom", "start", "end", "type", "ID"]

    # Lazy evaluation with attr_fields parameter
    lazy_result = pb.scan_gff(path, attr_fields=["ID"]).select(columns).collect()

    # Eager evaluation with attr_fields parameter
    eager_result = pb.read_gff(path, attr_fields=["ID"]).select(columns)

    # Sort for stable comparison
    lazy_sorted = lazy_result.sort(by=columns)
    eager_sorted = eager_result.sort(by=columns)

    # Verify they have the same schema
    assert lazy_sorted.schema == eager_sorted.schema

    # Verify they have the same data
    assert lazy_sorted.equals(eager_sorted)

    # Verify ID column is directly accessible (not nested)
    assert "ID" in lazy_sorted.columns
    assert "ID" in eager_sorted.columns
    assert lazy_sorted["ID"].dtype == pl.String
    assert eager_sorted["ID"].dtype == pl.String


def test_gff_attr_fields_multiple_attributes():
    """Test that multiple attributes can be extracted correctly in both lazy and eager modes."""
    path = f"{DATA_DIR}/io/gff/gencode.v38.annotation.gff3.bgz"
    attr_fields = ["ID", "gene_name", "gene_type"]
    columns = ["chrom", "start", "end", "type"] + attr_fields

    # Lazy evaluation
    lazy_result = pb.scan_gff(path, attr_fields=attr_fields).select(columns).collect()

    # Eager evaluation
    eager_result = pb.read_gff(path, attr_fields=attr_fields).select(columns)

    # Sort for stable comparison
    lazy_sorted = lazy_result.sort(by=columns)
    eager_sorted = eager_result.sort(by=columns)

    # Verify results match
    assert lazy_sorted.schema == eager_sorted.schema
    assert lazy_sorted.equals(eager_sorted)

    # Verify all requested attribute columns are present
    for attr in attr_fields:
        assert attr in lazy_sorted.columns
        assert attr in eager_sorted.columns
        assert lazy_sorted[attr].dtype == pl.String
        assert eager_sorted[attr].dtype == pl.String


@pytest.mark.parametrize("columns", [["attributes"], ["ID"]])
@pytest.mark.parametrize("predicate_pushdown", [True, False])
def test_gff_second_projection_preserves_filter(columns, predicate_pushdown):
    path = f"{DATA_DIR}/io/gff/gencode.v38.annotation.gff3"
    filtered = (
        pb.scan_gff(path, predicate_pushdown=predicate_pushdown)
        .filter(pl.col("type") == "gene")
        .select(columns)
    )

    expected = filtered.collect()
    assert expected.height == 1
    pl.testing.assert_frame_equal(filtered.select(columns).collect(), expected)


def test_gff_second_projection_preserves_computed_id():
    path = f"{DATA_DIR}/io/gff/gencode.v38.annotation.gff3"
    genes = (
        pb.scan_gff(path)
        .select(pl.col("ID").str.to_lowercase().alias("ID"))
        .filter(pl.col("ID").str.starts_with("ensg"))
        .select("ID")
        .collect()
    )
    assert genes["ID"].to_list() == ["ensg00000223972.5"]


def test_gff_filter_after_projection_reaches_datafusion(monkeypatch):
    import polars_bio.pushdown as pushdown

    pushed_plans = []
    apply_predicate_pushdown = pushdown.apply_predicate_pushdown

    def spy(query_df, predicate, *args, **kwargs):
        query_df, needs_client = apply_predicate_pushdown(
            query_df, predicate, *args, **kwargs
        )
        pushed_plans.append(query_df.optimized_logical_plan().display_indent())
        return query_df, needs_client

    # The scan callback imports this helper from pushdown at execution time.
    monkeypatch.setattr(pushdown, "apply_predicate_pushdown", spy)
    ids = (
        pb.scan_gff(f"{DATA_DIR}/io/gff/multi_chrom.gff3.gz")
        .select(["chrom", "ID"])
        .filter(pl.col("chrom") == "chr1")
        .select("ID")
        .collect()
    )

    assert ids.height == 90
    # The indexed GFF provider must receive the chrom filter, not only Polars.
    assert len(pushed_plans) == 1
    scan = next(line for line in pushed_plans[0].splitlines() if "TableScan" in line)
    assert "filters=[" in scan and 'chrom = Utf8("chr1")' in scan


@pytest.mark.parametrize(
    "scan,path,column,kind,expected",
    [
        (
            pb.scan_gff,
            "gff/gencode.v38.annotation.gff3",
            "ID",
            "gene",
            "ENSG00000223972.5",
        ),
        (pb.scan_gtf, "gtf/test.gtf", "gene_id", "transcript", "ENSG00000111640.16"),
    ],
)
@pytest.mark.parametrize("projection_pushdown", [True, False])
def test_annotation_second_select_prunes_attributes(
    monkeypatch, scan, path, column, kind, expected, projection_pushdown
):
    import polars_bio.pushdown as pushdown

    plans = []
    project = pushdown.apply_projection_pushdown

    def spy(*args, **kwargs):
        df, needs_client = project(*args, **kwargs)
        plans.append(df.optimized_logical_plan().display_indent())
        return df, needs_client

    # The scan callback imports this helper from pushdown at execution time.
    monkeypatch.setattr(pushdown, "apply_projection_pushdown", spy)
    result = (
        scan(f"{DATA_DIR}/io/{path}", projection_pushdown=projection_pushdown)
        .select([column, "attributes", "type"])
        .filter(pl.col("type") == kind)
        .select(column)
        .collect()
    )

    assert result.to_dict(as_series=False) == {column: [expected]}
    if projection_pushdown:
        assert len(plans) == 1
        table_scan = next(line for line in plans[0].splitlines() if "TableScan" in line)
        assert "attributes" not in table_scan
        assert column in table_scan
    else:
        assert plans == []


def test_gff_attribute_name_with_quote_is_a_literal_identifier(tmp_path):
    path = tmp_path / "quoted.gff3"
    path.write_text('##gff-version 3\nchr1\ttest\tgene\t1\t10\t.\t+\t.\ta"b=value\n')
    result = pb.scan_gff(str(path)).select(['a"b', "chrom"]).select('a"b').collect()
    assert result.to_dict(as_series=False) == {'a"b': ["value"]}
