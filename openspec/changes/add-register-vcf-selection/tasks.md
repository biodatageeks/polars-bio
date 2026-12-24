## 1. Registration contract

- [ ] 1.1 Add a synthetic two-sample VCF regression based on #537. Query the registered table through `pb.sql` and assert the resulting schema and values.
- [ ] 1.2 Cover each option independently, omitted and explicit `None`, empty lists, missing and repeated samples, a single-sample file, and reversed sample order. Compare with `scan_vcf` on the same fixtures.
- [ ] 1.3 Check an existing positional call and coordinate handling, including the global default and explicit overrides.

## 2. Public API and verification

- [ ] 2.1 Add the two keyword-only parameters and forward them unchanged to `SQL._register_variant`. Keep the existing table registration and validation paths.
- [ ] 2.2 Document the defaults and show an SQL example for a multisample file in the docstring and reading guide.
- [ ] 2.3 Run the new regression plus `tests/test_vcf_format_columns.py`, `tests/test_register_coordinates.py`, `tests/test_vcf_scalar_parse_error.py` and `tests/test_bcf_io.py`. Record the results.
