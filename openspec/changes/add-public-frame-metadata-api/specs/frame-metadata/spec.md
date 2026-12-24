## ADDED Requirements

### Requirement: Typed public access to frame metadata

The package SHALL support `from polars_bio import frame_metadata` and expose
the following typed functions. Here `Frame` means `pl.DataFrame | pl.LazyFrame`
and `T` represents the destination frame type.

```python
from typing import Any, TypeVar
import polars as pl

Frame = pl.DataFrame | pl.LazyFrame
T = TypeVar("T", bound=Frame)

def get(frame: Frame) -> dict[str, Any]: ...
def set(frame: Frame, **values: Any) -> None: ...
def copy(source: Frame, result: T) -> T: ...
def clear(frame: Frame) -> None: ...
```

#### Scenario: Explicit import in a fresh process

- **GIVEN** a Polars frame created before any polars-bio import
- **WHEN** a module imports `frame_metadata` and calls `frame_metadata.set(frame, origin="lab")`
- **THEN** `frame_metadata.get(frame)["origin"]` returns `"lab"` without a separate registration import

#### Scenario: Type checking an installed package

- **WHEN** a downstream type checker checks a call to `copy` from a DataFrame to a LazyFrame
- **THEN** the inferred return type is `pl.LazyFrame`
- **AND** the reverse call returns `pl.DataFrame` and passing a string as the destination is flagged

### Requirement: Complete metadata shared with the existing provider

The functions SHALL use the same frame-owned metadata and namespace ownership
checks as the existing provider. Operations SHALL leave frame data unchanged
and SHALL NOT execute a lazy query.

#### Scenario: Update and inspect custom keys

- **GIVEN** a frame carrying `coordinate_system_zero_based=True` through `config_meta`
- **WHEN** a caller sets `origin="first"` and then `origin="second"` through the public functions
- **THEN** both interfaces expose the updated origin and the original coordinate flag
- **AND** `get` returns a shallow snapshot whose top-level edits do not affect the frame
- **AND** the curated `pb.get_metadata` view continues to omit the custom origin key

#### Scenario: Clear an existing frame twice

- **GIVEN** a previously obtained `config_meta` accessor for a tagged frame
- **WHEN** the caller calls `clear` twice
- **THEN** each call returns `None` and both `get` and the accessor's `get_metadata()` return `{}`

#### Scenario: Conflicting provider

- **WHEN** another provider has replaced the registered namespace and a public operation is attempted
- **THEN** the operation raises the existing provider conflict error before reading or mutating metadata

### Requirement: Replace destination metadata explicitly

`copy` SHALL return the destination object itself with the complete source
metadata, replacing the destination's prior metadata. Distinct frames SHALL
have independent top-level dictionaries.

#### Scenario: Restore metadata after a join

- **GIVEN** a source with custom keys and a coordinate flag and a join result with a stale destination-only key
- **WHEN** the caller explicitly copies metadata from the source to the result
- **THEN** the result has exactly the source keys and values, including the coordinate flag
- **AND** clearing the source afterwards leaves the result's metadata intact

#### Scenario: Empty source and self-copy

- **WHEN** the source is untagged and the destination is tagged
- **THEN** copying leaves the destination untagged
- **WHEN** a tagged frame is copied to itself
- **THEN** its identity and metadata are preserved
