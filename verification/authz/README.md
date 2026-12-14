# Authorization call graph

`mir_graph.rs` is a compiler wrapper for Rust nightly 2026-06-28.
It requires the `rustc-dev` component of the same toolchain.
It emits the resolved MIR graph before code generation for each compiled workspace crate, including feature-unified crates.
Use a fresh output directory for each qualification profile, and rebuild the audited artifact with that wrapper so the output and feature vector describe the same compilation.
Set `RTDB_AUTHZ_RUST_SYSROOT` to the wrapper toolchain's sysroot and `RTDB_AUTHZ_MIR_OUTPUT` to the profile's export directory.
Set `RUSTC_WORKSPACE_WRAPPER` to the compiled wrapper when building the artifact during qualification.

`call_graph.py POLICY --mir PROFILE DIRECTORY` links the exports for each profile and walks the resulting graph.
The policy lists exact workspace crate features, the artifact crate, its entrypoints, reviewed authority consumers and terminal effects.
The profile must account for every workspace crate in that export directory.
The entrypoint map classifies each listener and each standalone egress or maintenance entry as `public`, `client`, or `host`.
The linker independently requires entries for compiled C ABI functions, including private table callbacks, and implementations of request methods on the framed peer, peer extension, peer adapter, tonic and Flight protocol traits.
Every implementation is checked from its own entrypoint, including one introduced by a feature during assembly.
Public entrypoints can use a reviewed `public-release` sink for process-owned health or public discovery.
Any path from a public entrypoint to a protected effect blocks qualification, even through a client or host authority consumer.
Only public entrypoints can use a public sink, including when a client answer comes from a cache.
Any extra compiled external symbol must also be classified.
Each profile declares `constructors` for every consumed authority type, using the nominal type name before its generic arguments.
Each constructor entry binds a compiled definition path to its permitted entrypoint origins.
The MIR report records the nominal type of every ADT aggregate built by a function.
A reachable aggregate for a sealed authority type must come from its reviewed constructor and origin.
An alternate constructor fails qualification even in a profile that reports other OPEN paths.
A deferred edge crosses a queue or another ownership handoff and restarts the admission check at its destination.
An external leaf entry is a review assertion that the boundary cannot call back into protected RTDB operations.
A closed dispatch entry asserts that the compiled profile contains every implementation of that method, and the graph follows each implementation and any default body.
Missing arguments, effects, feature profiles and dynamic dispatch evidence fail the gate.
`--allow-open` reports reviewed exceptions for implementation work and cannot qualify a release.

`test_call_graph.py` exercises the checker with generated graphs and checks that its qualification command requires the compiler export.

## Gates

CI (`.github/workflows/rtdb.yml`) holds two checks on every commit, and the `release` job needs both:

* the `gate` job runs `python3 -B verification/authz/test_call_graph.py`;
* the `authz-exporter` job compiles `mir_graph.rs` against its pinned nightly with `rustc-dev`.

Release qualification is a separate gate, run once per deployment profile from the repository root:

```sh
rustup toolchain install nightly-2026-06-28 --profile minimal --component rustc-dev,llvm-tools
rustc +nightly-2026-06-28 --edition 2024 -O verification/authz/mir_graph.rs -o target/authz/mir_graph
sysroot="$(rustc +nightly-2026-06-28 --print sysroot)"
# Per PROFILE, with the features the policy lists for it:
LD_LIBRARY_PATH="$sysroot/lib" DYLD_LIBRARY_PATH="$sysroot/lib" RTDB_AUTHZ_RUST_SYSROOT="$sysroot" \
  RTDB_AUTHZ_MIR_OUTPUT="$PWD/target/authz/mir/PROFILE" RUSTC_WORKSPACE_WRAPPER="$PWD/target/authz/mir_graph" \
  CARGO_TARGET_DIR="$PWD/target/authz/build/PROFILE" cargo +nightly-2026-06-28 build --locked -p rtdb-cli --features FEATURES
python3 -B verification/authz/call_graph.py POLICY --mir PROFILE target/authz/mir/PROFILE
```

The qualification gate does not yet run in CI or bind `release`, because two things it requires do not exist yet:

* No RTDB production policy is checked in.
  It still needs the remaining listener inventory, concrete dynamic targets, terminal effects, and phase-specific authority consumers.
  HTTP and Pgwire protocol entrypoints without a recognized trait or ABI export still need explicit inventory.
* The exporter refuses the first RTDB crate it compiles.
  Under `cargo check -p rtdb-value` it stops with `authorization graph has ambiguous MIR definition paths`.
  The serde derives expand inside anonymous `const _` scopes, where `def_path_str` prints the same path for distinct visitor methods, such as `<domain::tenant::_::<impl Deserialize<'de> for TenantSelector>::deserialize::__FieldVisitor as Visitor<'de>>::visit_str`.
  The exporter needs a definition key that is unique in the crate, stays stable across compilations and is still nameable by a policy.

The exporter still reports function pointers, open trait dispatch and unenumerated destructor calls as unresolved.
