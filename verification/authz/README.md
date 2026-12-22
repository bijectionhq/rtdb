# Authorization call graph

`mir_graph.rs` is a compiler wrapper for Rust nightly 2026-06-28.
It requires the `rustc-dev` component of the same toolchain.
It emits the resolved MIR graph before code generation for each compiled workspace crate, including feature-unified crates.
Build scripts run on the build host and are not linked into the artifact, so the wrapper exports no graph for them.
Use a fresh output directory for each qualification profile, and compile the audited artifact's crates with that wrapper so the output and feature vector describe the same compilation.
The export runs after analysis, so `cargo check --release` reaches every workspace crate of the release build with the same features and `cfg`, without code generation.
Set `RTDB_AUTHZ_RUST_SYSROOT` to the wrapper toolchain's sysroot and `RTDB_AUTHZ_MIR_OUTPUT` to the profile's export directory.
Set `RUSTC_WORKSPACE_WRAPPER` to the compiled wrapper when compiling the artifact during qualification.

The exporter keys every function, trait method and nominal type by the path `def_path_str` prints with the crate name and without re-export or trimmed paths, such as `<rtdb_cell::peer::node::NodeHandler as rtdb_cell::peer::Handler>::handle` or `rtdb_trust::authorization::Authorized::<rtdb_trust::authorization::DatabaseTarget>::into_reader_scope`.
A caller in one crate and the callee's own export therefore name the same definition.
A segment reserved in the compiling crate's edition prints as a raw identifier, such as `arrow_flight::r#gen`.
That path is not unique inside anonymous scopes, where serde derives place their visitors.
A local definition that shares its printed path with another local definition is keyed by that path, `@`, and its full disambiguated definition path, whose `{impl#N}` and `name#N` segments separate the two.
That suffix is unique in the crate and stable for the same source.
A reference to such a definition from another crate does not resolve, and remains an unresolved external edge.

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
Polling or dropping a local future can also give the caller a direct edge to an async function's body.
The exporter records `async_body` for every definition, either null or the compiler-generated function body's symbol and the ADTs it captures by value.
The checker requires an async consumer to own its reviewed argument in both the signature and the body.
Only a caller directly invoking that consumer under the matching origin shares that admission on its direct edge to the same body.
Separate pollers, deferred edges and ordinary async blocks receive no such admission.
A relay entry names a reviewed verifier that a host entrypoint calls to act for a client on that client's own signed request, such as Control publishing a copy that a host relayed.
Entered from its source origin, the verifier and its call subtree take the `relayed` origin, whose premise is `permit` and which starts with no admitted effects.
A constructor reviewed for `relayed` can then build the client's authority only inside that subtree, and a host-origin construction anywhere else still fails as unreviewed.
An internal authority starts at a reviewed host constructor.
Construction admits no effect in the caller.
Only a host path through a consumer taking the exact type by value admits the reviewed effects in that consumer's subtree.
A carried authority instead transfers already admitted effects from where it is minted to where it is spent, such as the one release of an answer page.
An effect boundary that spends one is mediated on its own when its compiled signature takes that type by value, whatever its callers admitted.
The type is constructed only by its reviewed constructors, and only where every effect it carries is already admitted, which is inside the reviewed consumer of the permit or configured read that mints it.
An external leaf entry is a review assertion that the boundary cannot call back into protected RTDB operations.
A closed dispatch entry asserts that the compiled profile contains every implementation of that method, and the graph follows each implementation and any default body.

The export records, for each call, every ADT its generic arguments name, and for each trait method implementation, every ADT its implementation's self type names.
External code reaches workspace code only through the trait methods of the types it is instantiated with, the closures and coroutines it is handed, the destructors of its type arguments, and trait objects.
So a call's flowing ADTs add edges to their implementations of non-workspace traits, in the context of that call, and the external call itself becomes a leaf once its crate is a reviewed `external_crates` entry.
A trait method called on a type parameter is reported as `generic:`, and on a trait object or an associated type projection as `dispatch:`.
A `generic:` call of a non-workspace trait method is covered by the flows at the call that instantiates the parameter.
A `generic:` or `dispatch:` call of a workspace trait method stays unresolved unless that method is closed dispatch.
A trait object in a generic argument reports a `dispatch:` site for each method of its principal trait, because the generic callee can call it.
An unsizing coercion of a concrete type to a trait object is reported as `unsize:` with the trait's crate.
For a workspace trait the vtable's calls are the `dispatch:` sites that use it, so the checker drops the coercion.
For a non-workspace trait, external code can call the vtable later, outside the coercing call's context, so the coercion stays unresolved until reviewed, and a `dispatch:` call of a non-workspace trait method is left to that review.
Missing arguments, effects, feature profiles and dynamic dispatch evidence fail the gate.
`--allow-open` reports reviewed exceptions for implementation work and cannot qualify a release.

## Policy schema

The checker refuses a policy whose structure is wrong before it reads any export.
A policy holds only `profiles`, a non-empty object from profile name to profile.
Each profile holds exactly these required fields and any of the optional ones:

| Field | Shape |
| --- | --- |
| `artifact` | The audited artifact's crate name, which must be a key of `crate_features`. |
| `features` | The artifact crate's enabled features, equal to its `crate_features` entry. |
| `crate_features` | Every compiled workspace crate name mapped to its distinct enabled features, including `default` when Cargo enables it. |
| `entrypoints` | A non-empty map from definition key to origin: `public`, `client` or `host`. |
| `boundaries` | A map from definition key to exactly `{"effect"}`, naming `read`, `stage`, `order`, `release` or `public-release`, or `{"effect", "spends"}` for a protected effect spending a carried authority, or `{"authority", "consumes", "allows"}` for a `permit` or `internal` consumer, its exact type and a non-empty list of distinct protected effects. |
| `constructors` | One entry per consumed or carried nominal type mapping each constructor to a non-empty list of origins, either `client` or `relayed` for permits and carried authorities, or only `host` for internal authorities. |
| `authority_types` | Optional map keyed by nominal type before generic arguments, each entry holding a non-empty `review` and exactly one non-empty list of distinct protected effects, `allows` for a carried authority or `internal` for a host authority. |
| `external_leaves` | Optional distinct definition keys without MIR that cannot call back into RTDB, disjoint from `entrypoints`. |
| `external_crates` | Optional map from a non-workspace crate name to its review: calls into that crate reach workspace code only through the modelled flows, closures, destructors and trait objects. |
| `closed_dispatch` | Optional distinct trait method keys whose every implementation is compiled in the profile. |
| `relays` | Optional map from a non-entrypoint verifier's definition key to exactly `{"from", "review"}`: the origin `host` it is entered from, and the review of how it verifies the client's request on that path. |
| `dispatches` | Optional map from definition key to the non-empty list of its deferred edges. |
| `open` | Optional map from definition key to the non-empty list of its reviewed OPEN problem kinds. |

Each internal type requires at least one internal consumer, and every internal consumer requires an internal type covering its effects.
An internal type cannot serve as a permit or be spent directly at a terminal effect.

`test_call_graph.py` exercises the checker with generated graphs and checks that its qualification command requires the compiler export.
It also holds the checked-in policy to this schema, to the workspace's crates and declared features, to the release matrix, and to the CI job that checks each of its profiles.

## RTDB release policy

`policy.json` holds the `release` profile: the `rtdb` binary of `rtdb-cli` with the features `rust/release/matrix.json` selects for the release image, and the enabled features of each of the 75 workspace crates it compiles.
Its entrypoints are the listener installations and request callbacks of that binary:

* `client`: the pgwire connection driver, the shared gRPC path router that serves the Native, Data, Cell and Admin services, every Flight SQL method, the tonic method callbacks of the Native session service and of the adapter services' shared dispatch handler, the cell's pgwire and HTTP/2 ingress, and the pool relay and cell ingress callbacks into a node's gRPC listener;
* `public`: the health listener's probe handler;
* `host`: the control, node and follower peer handlers and their adapter admission, the idle-owner peer extension and its mark callback, Control's operator service, the node maintenance peer extension, the worker job connection and the zone's peer cache connection.

Its `permit` consumers are the by-value projections of `Authorized<DatabaseTarget>` into a reader scope, an answer release, a write admission and a copy-export actor, of `Authorized<MemberPageTarget>` into a family member page's answer release, of `Authorized<FootprintTarget>` into a footprint release, of `Authorized<DirectoryPageTarget>` into a directory release, of `FenceEnrollmentRead` into an enrollment release, of `ConfiguredRead` and `ConfiguredFootprint` into configured answer releases, of `RelayPeer` into a relayed release, and of `Authorized<CopyExportTarget>` into the recorded export provenance.
Its constructor inventory admits only `authorize`, `authorize_member_page`, `authorize_directory_page`, `authorize_footprint` and `bind_copy_actor` for `Authorized`, `Principal::configured_read` for `ConfiguredRead`, `Principal::fence_enrollment_read` for `FenceEnrollmentRead`, `Principal::configured_footprint` for `ConfiguredFootprint` and `RelaySession::answer` for `RelayPeer`, from client entrypoints and from its one relay: Control's `copy_export`, which opens the client's signed consent to the exact publication before admitting the relayed chain.
Its one authority type is `AnswerRelease`, constructed by `AnswerRelease::bounded` and `AnswerRelease::for_configured_read` inside those consumers.
The adapter enables Trust's `relay` feature so `AnswerRelease::relayed` can consume a move-only proof from the serving connection in the requested data pool.
The release cannot outlive the peer deadline, either handshake clock or one local answer window.
The four spend boundaries are `DeliveryGrant::deliver` for pgwire, `StreamEgress::admit` for local grants, `StreamEgress::admit_relay` for a bounded remote answer and `ReleasedFrames::cleared` for unary replies and stream batches including each relayed Changes frame.
Directory permits recheck feed intervals, disclosed deadline births, the destination route or the whole journal at current roots.
Enrollment permits bind the revalidated actor to its own lineage after observing database disposal.
A capability actor consumes a fresh observation through `AnswerRelease::for_fence_enrollments`, and only a configured actor takes the configured release.
Cell and Data spend unary releases in `released_reply`, and each database event or pool watch page spends its queued release through the same single-frame boundary.
Footprint permits require whole-database ReadFootprint on the exact birth at the current roots or the configured grant on the bound name.
Each unary batch joins the releases of its answered entries and each change feed floor advance joins those of its admitting interest authorities.
Its other terminal effects are the S3 and filesystem blob reads.
Its closed dispatch makes every compiled `BlobStore` implementation a callee of each dynamic `read` and `get_tagged`, so a read through a trait object reaches the S3 and filesystem effects.

The internal type `rtdb_cell::peer::node::HostLifecycleRead<T>` owns one request.
Only `NodeHandler::handle` calls its private `admitted` constructor, after admitting the peer for the operation.
`LifecycleActs::seal_peer_terminal` consumes the terminal seal from Control or a live same-pool member before `seal_terminal` can read conflicting register evidence through `get_tagged`.
`Seats::recover_fences` consumes Control's fence request before the ledger or directory can open a sealed reader and reach `read` through `UnitStore::head_fresh`.
Each consumer admits only `read`.
The local pool desk shares the seal implementation and never enters the peer mint or either host consumer.
Regenerate the release export to confirm the constructor and owned arguments in optimized MIR and check all four store paths.

The policy does not yet qualify the release.
The [read architecture record](../../dev/architecture/read.md#remaining-release-gates) tracks the remaining HTTP/2 release gates.
The node and protocol drivers still reach transports and handlers through trait objects and function pointers that the export reports as unresolved, and the answer egress is reached only inside generic external code, so the absence of a client-entered unmediated effect proves nothing yet.
Every call into a non-workspace crate is an unresolved external edge until it is reviewed as an external leaf, and so is every destructor defined outside the workspace.

## Gates

CI (`.github/workflows/rtdb.yml`) holds two checks on every pull request and release tag, and the `release` job needs both:

* the `gate` job runs `python3 -B verification/authz/test_call_graph.py`;
* the `authz-exporter` job compiles `mir_graph.rs` against its pinned nightly with `rustc-dev`, exports the `release` profile with the release matrix features under `RUSTC_WORKSPACE_WRAPPER`, and runs `call_graph.py` on that export against `policy.json`.

The `authz-exporter` job keeps the export and the checker's report as the `authz-call-graph` artifact, whether or not the profile qualifies, so the policy can be reviewed against the exact compiled inventory.
Its checker step fails until the release profile qualifies, and so it holds `release`.

The same qualification runs locally from the repository root:

```sh
rustup toolchain install nightly-2026-06-28 --profile minimal --component rustc-dev,llvm-tools
mkdir -p target/authz/mir/release
rustc +nightly-2026-06-28 --edition 2024 -O verification/authz/mir_graph.rs -o target/authz/mir_graph
sysroot="$(rustc +nightly-2026-06-28 --print sysroot)"
LD_LIBRARY_PATH="$sysroot/lib" DYLD_LIBRARY_PATH="$sysroot/lib" RTDB_AUTHZ_RUST_SYSROOT="$sysroot" \
  RTDB_AUTHZ_MIR_OUTPUT="$PWD/target/authz/mir/release" RUSTC_WORKSPACE_WRAPPER="$PWD/target/authz/mir_graph" \
  CARGO_TARGET_DIR="$PWD/target/authz/build/release" \
  cargo +nightly-2026-06-28 check --release --locked -p rtdb-cli --features rtdb-cli/cloudwatch
python3 -B verification/authz/call_graph.py verification/authz/policy.json --mir release target/authz/mir/release
```

The exporter turns each drop into edges to the destructors its type's drop glue can run: an ADT's own `Drop::drop` and those of its fields, the elements of tuples, arrays and slices, and the captures of closures and coroutines.
A destructor defined outside the crate can drop its type arguments through pointers its fields do not name, so the exporter also drops those arguments.
Dropping a suspended local coroutine runs the drops of its own body, so the coroutine is a callee of the drop.
The exporter still reports function pointers, open trait dispatch and the drop of a trait object, type parameter or external coroutine as unresolved, naming the dropped type.
