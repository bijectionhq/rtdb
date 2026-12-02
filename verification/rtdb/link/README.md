# Verus-to-Lean links

The translator and bridge were ported from Logkeeper `6d8dbb8d946f8dbc32164f78ee9c2e743c5e74ce`.
From the repository root, run `python3 verification/rtdb/link/run.py --selftest` for the translation, equivalence, axiom and mutation checks.
Run without flags to check the registered production areas, or pass `--area <name>` for one.
Use `--emit` to print the generated Lean module.

Add each Rust source definition and Lean reference to `specs.json` under its area.
Use a null reference for helpers called by a linked definition.
Put the proofs in `areas/<area>/Equivalences.lean` under `RTDB.Link.<area>`, with names `link_<rust_definition>`.
Import `RTDB.Link.Generated` and the Lean reference modules.
Update the [inventory](inventory.md) with the projections and contracts the link relies on.

A control identifies a unique text mutation in a selected Rust source or in the area's Lean proof file.
The runner requires the mutated generated module to elaborate and then requires the named equivalence proof to fail.
All generation and mutations happen in a temporary Lake package.
