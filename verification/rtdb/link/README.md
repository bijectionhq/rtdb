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

## Portable runner

The portable Logkeeper runner in `vendor/` is pinned to pushed main `907a3caabf048bf6fe5ebd351efa277d2b75c3fe`.
Run `python3 verification/rtdb/link/vendor/run.py --selftest` for its standalone fixture.
The RTDB area registry uses the established entry point above while fixed-width array links move to the portable runner's vector carrier.
