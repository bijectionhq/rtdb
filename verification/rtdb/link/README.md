# Verus-to-Lean links

The RTDB entry point uses the vendored Logkeeper generator with the RTDB registry, representation mappings, theorem audit and mutation controls.
From the repository root, run `python3 verification/rtdb/link/run.py --selftest` for the translation, equivalence, axiom and mutation checks.
Run without flags to check the registered production areas, or pass `--area <name>` once for each area you want.
A passing area is kept under the digest of everything its proofs read, on this machine and in S3, and is not checked again. `--no-cache` checks it again and records nothing.
`python3 verification/rtdb/verify_changed.py --list` prints the Lean, Verus and Link proofs that the branch can affect. Without `--list` it runs them.
Use `--emit` to print the generated Lean module.

Register a Rust definition with a marker on the line directly above its `fn`: `// lean-link: <area> = <Lean name>`.
Leave out ` = <Lean name>` for helpers called by a linked definition.
The same marker without a reference above a struct, enum or type alias names a Rust carrier the emitter declares from source.
[registry.py](registry.py) takes the file and the name from the source and refuses a marker that is malformed, repeated or not directly above a definition.
Only the definitions of the pinned Logkeeper revision, whose source is outside this repository, are registered in `specs.json`.
Put the proofs in `areas/<area>/Equivalences.lean` under `RTDB.Link.<area>`, with names `link_<rust_definition>`.
Import `RTDB.Link.Generated` and the Lean reference modules.
Update the [inventory](inventory.md) with the projections and contracts the link relies on.

## Start an area from a Rust module

`python3 -B verification/scaffold_link.py --file rust/crates/<crate>/src/<module>.rs --area <name>` prints the files that a decision module needs here as one diff, and `--write` writes them.
It runs no compiler, prover or test.

* In the module: a contract for each `pub fn` without one, over a specification whose body is `arbitrary()`, and a marker above each open specification that the generator can translate and above each type that it names.
* In Lean: the mirrors of those types and a definition for each specification with the body `sorry`, in `RTDB/<Subsystem>/<Name>.lean`, with its import below `RTDB.lean`.
* Here: `areas/<area>/Equivalences.lean` with a map for each type and a theorem for each definition, `controls.json`, and the row of the [inventory](inventory.md).
* In `verification/verus/<area>/`: `proof.rs`, `laws.rs` and `area.json` with its callers, required functions and controls. An area that exists gets the module as one more mount.
* In `verification/rtdb/inventory.tsv`: every row that `check_inventory.py` asks for.

A second run adds only what is missing, so run it again after the module gains a function or a specification gets its body.
`--lean` names another namespace, `--link-area` another Link area, `--carrier Rust=Lean` a type that Lean has already, and `--owner` the owner of the rows.

Lines that begin with `open:` say what the tool left out and why: a function that writes through `&mut`, a method (the generator reads none), a specification that the generator refuses, a function without a line to mutate, or an import that `proof.rs` must stand in for.
Every text that begins with `TODO` is the author's to write.
Each control is a guess: check that its defect is real, that the contract refuses it, and that the category is the one that Verus reports.
The area fails until every `arbitrary()` and `sorry` is replaced.
The tables that `proof_index.py` renders and the entry in `VERIFY-DEBT.md` are not written.

## Controls

A control identifies a unique text mutation in a selected Rust source or in the area's Lean proof file.
The runner requires the mutated generated module to elaborate and then requires the named equivalence proof to fail.
All generation and mutations happen in a temporary Lake package.

## Portable runner

The portable Logkeeper runner in `vendor/` is pinned to pushed main `907a3caabf048bf6fe5ebd351efa277d2b75c3fe`.
Run `python3 verification/rtdb/link/vendor/run.py --selftest` for its standalone fixture.
The shared generator represents fixed-width arrays as Lean vectors.

## Pinned Logkeeper rules

The `logkeeper_law` area reads Rust postconditions and specs from the revision common to Cargo.lock and lake-manifest.json.
The `logkeeper/` prefix in the registry names that Git tree.
The runner reads committed blobs and applies controls to in-memory copies.
A full run uses the temporary Lake package's dependency checkout.
Offline `--emit` needs the selected commit in the local Lake package or Cargo Git cache.
The equivalences cover the named scalar projections.
Allocation, I/O ordering, clock accuracy and the provenance of the charged counts are separate obligations.
