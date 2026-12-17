<!-- OPENSPEC:START -->
# OpenSpec Instructions

These instructions are for AI assistants working in this project.

Always open `@/openspec/AGENTS.md` when the request:
- Mentions planning or proposals (words like proposal, spec, change, plan)
- Introduces new capabilities, breaking changes, architecture shifts, or big performance/security work
- Sounds ambiguous and you need the authoritative spec before coding

Use `@/openspec/AGENTS.md` to learn:
- How to create and apply change proposals
- Spec format and conventions
- Project structure and guidelines

Keep this managed block so 'openspec update' can refresh the instructions.

<!-- OPENSPEC:END -->

## Code review

Report defects that change what a user gets:
- wrong results, panics, data loss, races, and documented behaviour that is broken;
- coordinates that do not follow the documented convention: 1-based closed by default, 0-based half-open with `use_zero_based=True`. Exception: a VCF/BCF path given directly to a range operation is read 0-based by default ("Coordinate systems support" in `docs/features/reading.md`);
- file formats that are read or written against their standard. Quote the passage of the standard;
- security problems: unsound `unsafe` code or Python/Arrow memory used after it is freed, unbounded memory use from a crafted file, input that ends up in generated SQL, credentials of object stores in logs or errors.

When a reader, writer or range operation has a defect, check its siblings (other formats, `scan_*` and `read_*`, SQL) for the same one.

Say for each finding which input triggers it and what comes out wrong. Do not report style, naming or formatting.
