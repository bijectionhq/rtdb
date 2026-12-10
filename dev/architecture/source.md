# Source subsystem

Spec: [source.allium](../../spec/source.allium) · Lean namespace: `RTDB.Source` · Crates: `rtdb-source-state`, `rtdb-record-decode`, `rtdb-pg-codec`, `rtdb-outbound`, `rtdb-source`, `rtdb-source-postgres`, `rtdb-source-kafka`.

## Scope and invariants

`rtdb-source-state` owns persisted source values (`SourceBinding`, `Mark`, `Cursor`, `Frontier`, `UpstreamId`, `DecodeEnvironment`, `PendingRelease`) and the passive `SourceRegister`.
`rtdb-source` owns the closed `SourceKinds` registry, `SourceSupervisor` Active Object, per-site fault classification (`UpstreamOutage` vs binding-halting faults), payload-free quarantine routing, head-free upstream lease release, and stateless wake probing.
`SourceKinds` implements the transaction layer's `SourceRuntime` port.
The adapter decodes BindSource and UnbindSource once after service admission.
The lifecycle desk receives a typed database and retry key, and a bind also carries its typed declaration and optional cursor.
The writer projects `SourceDemand` from the committed `SourceRegister` for a parked disposition.
The cell places that typed envelope in its due report and checks the exact demand again after probing.
The host delegates the probe and upstream release to the node's ingestion `SourceKinds` instance.
Pool invitations are keyed by database and lease generation.
They read the current due report after claiming a generation and wait while the covering report is unpublished.
The pool's due owner sends successful superseded release evidence to the already seated writer, including across a same-pool peer connection.
It settles upstream work while parked and the next serving writer re-reports any still-unfolded release for idempotent settlement.
Drop projects the final lease from the drained cold root and dispatches it only after the terminal head proves the drop.
Control-register disposal keeps the drop evidence while any release invitation remains.
`rtdb-source-postgres` and `rtdb-source-kafka` are passive adapters over `rtdb-source`, `rtdb-outbound` and `rtdb-record-decode`.
Every transition routes through `Request::Source` and `decide_kernel`, and upstream acknowledgement uses `CommittedThrough` alone.
`rtdb-source-postgres` owns PostgreSQL source value admission and uses `rtdb-pg-codec` for upstream values and `rtdb-record-decode` for exact-conversion primitives.
`rtdb-source-import` translates legacy Java properties, JAAS, keystores, Connect converters/SMTs, and date patterns offline into typed source bindings and PEM TLS files (`rtdb-source-import keystore`).
Its `java_keystore` module is the only JKS and PKCS#12 decoder in the workspace; the runtime reads PEM key material alone.
