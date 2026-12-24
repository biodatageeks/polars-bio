# Select FORMAT fields and samples when registering a VCF table

## Why

[Issue #537](https://github.com/biodatageeks/polars-bio/issues/537) describes
a query that needs only the genotype of one sample. Today `register_vcf`
registers every sample and FORMAT field. An invalid value in an unwanted
field can prevent SQL from reading the nested genotype column.

## What Changes

Add two optional keyword-only parameters after the existing `use_zero_based`
argument. Both accept `list[str] | None` and default to `None`.

```python
pb.register_vcf(path, name="two_gt", format_fields=["GT"], samples=["S1"])
calls = pb.sql("SELECT genotypes FROM two_gt").collect()
```

Inserting these parameters in the positional slots used by `register_bcf`
would reinterpret existing calls that pass a chunk size. Keep the existing
positional order and match the selection semantics of the shared variant reader.

## Verification baseline

On the synthetic fixture in #537, the private registration helper and
`scan_vcf` in 0.38.0 both returned `["0/1"]` for GT and S1. Both raised
an invalid float error when selecting GT alone across both samples. Filtering
out S2 can therefore hide a failure to skip AF. The current master pins
`datafusion-bio-format-vcf` v1.17.3 and includes a regression for unselected
scalar fields in `tests/test_vcf_scalar_parse_error.py`. Check the two-sample
case against that dependency before attributing any failure to registration.

## Impact

The `vcf` capability gains SQL registration scenarios. Forward both options
through `SQL._register_variant` in `polars_bio/sql.py`. Keep string genotypes,
existing coordinate resolution, and lazy table registration. Leave the BCF,
VCF Zarr, and VCF scan/read APIs unchanged. The broader changes in PRs
#334 and #349 are independent of this request.
