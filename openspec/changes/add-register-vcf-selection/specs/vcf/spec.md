## ADDED Requirements

### Requirement: Select FORMAT fields and samples at VCF registration

`pb.register_vcf` SHALL accept independent keyword-only `format_fields` and
`samples` options of type `list[str] | None`. Each SHALL default to `None`,
meaning all header-defined fields or all samples respectively. The table
SHALL apply the selection when reading records and retain the genotype layout
of `scan_vcf` for the same file and options.

#### Scenario: Select one sample and one field

- **GIVEN** the two-sample fixture from #537 with a malformed AF value in S2
- **WHEN** the caller registers `format_fields=["GT"]` and `samples=["S1"]`
- **THEN** collecting `SELECT *` returns one row with `genotypes` equal to `{"GT": ["0/1"]}`

#### Scenario: Exclude a malformed field while keeping both samples

- **GIVEN** a two-sample VCF with FORMAT `GT:AF`, Float field `AF`, and calls `S1=0/1:0.5` and `S2=0/0:n/a`
- **WHEN** the caller registers `format_fields=["GT"]` and requests all samples
- **THEN** collecting `SELECT *` returns the row with GT values `["0/1", "0/0"]` in header order and no AF member in `genotypes`
- **AND** explicitly requesting AF and reading its values still reports the malformed field

#### Scenario: Sample selection alone preserves the other fields

- **GIVEN** a valid multisample file with S1 followed by S2 and distinct GT and DP values for each
- **WHEN** a caller registers it with `samples=["S2", "S1"]` and omits `format_fields`
- **THEN** SQL returns both GT and DP in S2, S1 order with each sample's values aligned

#### Scenario: Explicit lists follow the shared reader

- **WHEN** a caller supplies an empty list for either option, or requests repeated or unknown sample names
- **THEN** registration preserves the explicit lists and the resulting selection or validation error matches `scan_vcf` with those options

#### Scenario: Single-sample layout

- **WHEN** a file with just S1 is registered with `samples=["S1"]` and `format_fields=["GT"]`
- **THEN** SQL exposes the string call in the top-level `GT` column

### Requirement: Preserve existing VCF registration behavior

Registration SHALL keep the existing positional arguments, INFO selection,
coordinate rules, and lazy execution. Omitting both options SHALL be equivalent
to passing `None` for both.

#### Scenario: Existing positional call

- **WHEN** a caller registers a valid file with `pb.register_vcf(path, "v", ["DP"], 8)`
- **THEN** `8` still specifies the chunk size, INFO selection remains limited to DP, and all samples and FORMAT fields remain available

#### Scenario: Coordinates are independent of selection

- **GIVEN** a single-base variant at POS 100 and the default 1-based configuration
- **WHEN** the same GT selection is registered first with default coordinates and then with `use_zero_based=True`
- **THEN** SQL returns start and end values of `(100, 100)` and `(99, 100)` respectively
