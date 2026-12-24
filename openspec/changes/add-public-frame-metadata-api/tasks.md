## 1. Public contract

- [ ] 1.1 Exercise `from polars_bio import frame_metadata` in a fresh interpreter, including a frame constructed before import.
- [ ] 1.2 Cover snapshots, updates, live namespace access, clearing, and conflicts with a foreign namespace for both frame types.
- [ ] 1.3 Cover all four eager/lazy source and destination pairs, replacement of stale keys, self-copy, and an empty source. Verify lazy operations do not collect data.

## 2. Exposure and verification

- [ ] 2.1 Expose the typed submodule through the package. Delegate to the existing provider and preserve the destination type of `copy`.
- [ ] 2.2 Check a downstream example against a built wheel with a static type checker. Verify imports, return types and rejection of invalid frame inputs. Ensure type information is discoverable in the installed package.
- [ ] 2.3 Document complete versus curated metadata in `docs/features/metadata.md` and show explicit copying after a join with compatible provenance.
- [ ] 2.4 Run the new tests and existing frame, source, and coordinate metadata suites on supported Polars 1.x and 2.x versions.
