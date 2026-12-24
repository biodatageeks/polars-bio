# Expose typed access to complete Polars frame metadata

## Why

[Issue #531](https://github.com/biodatageeks/polars-bio/issues/531) describes
downstream code that imports polars-bio solely to register `config_meta`.
Deleting that apparently unused import can break a fresh process while the
test suite still passes. The curated `pb.get_metadata` view also omits
application-defined keys.

## What Changes

Expose a public `polars_bio.frame_metadata` module with typed `get`, `set`,
`copy`, and `clear` functions. A caller can use an ordinary, explicit import.

```python
from polars_bio import frame_metadata

frame_metadata.set(frame, coordinate_system_zero_based=True, origin="batch-a")
assert frame_metadata.get(frame)["origin"] == "batch-a"
frame_metadata.copy(frame, result)
frame_metadata.clear(result)
```

The caller decides whether a join or concatenation result still has the
source's coordinate system and provenance before copying them.

## Impact

Extend the `frame-metadata` capability described in
`internalize-frame-metadata`. Reuse the provider in
`polars_bio/_frame_metadata.py` and its ownership checks. Keep
`pb.get_metadata`, `pb.set_source_metadata`, `config_meta`, metadata
propagation, and serialization behavior unchanged. The public contract covers
Polars DataFrame and LazyFrame objects. Adapter and pandas APIs stay outside
this change.
