# Module cycles

Production top-level module cycles are tracked against `tools/crate-graph/cyclegate.py` (`cyclegate.Model`).

## Newly top-level acyclic crates

The following crates have zero top-level production module strongly connected components:

- `rtdb-adapter-services`: `protocol` sits below `cell`, and `verbs` injects peer directory verb dispatch into `cell::service::peer` via `PeerDirectoryVerbs`.
- `rtdb-client`: `FailoverRegion` and pure answer-checking helpers live in `evidence` below `answers`, `connections`, and `admin`.
- `rtdb-database`: `SpeculativeReadRelease` and `interrupted` live in `delivery` below `read` and `serving`.
- `rtdb-erasure`: `asked_step`, `joins`, and `searched_step` sit at crate root, `lost_databases` sits in `settlement`, and ledger-incident reporting on `ErasureStorage` sits in `passes::erasure`.
- `rtdb-host`: `resolved_analytical_endpoints` lives in `runtime` and `served_by_pool` lives in `process` below `follower`.
- `rtdb-log`: thin adapter over `logkeeper`; no top-level production cycles.
- `rtdb-plan`: `JoinBuildReason` and `JoinPlanEvidence` live in `join_evidence` below `physical` and `optimize`, while `conjuncts` and `key_side_of` live in `expr` and `catalog` below `side_index` and `rules`.
- `rtdb-query`: `ScanAdmissionBudget` lives in `scan_budget`, and `ExternalCatalogs`/`ExternalTables` live in `external_catalog` over `external_step`, all below `context`, `execution`, `external`, and `scan_admission`.
- `rtdb-tx`: `arm_commitment`/`commitments` live in `family::request::recorded` below `adapter`; `DueRoom`/`UncountedRows`/helpers and `least_read` sit below `index_derive` and `transact`; and `TransactState` staged-replay adapters and `encode_decided` live in `replay` above `transact` and `log_entry`.
- `rtdb-writer`: generic `Append<D>` and `bind_settled` live in `submitted` below `speculation` and `pipeline`.

## Remaining top-level mega-SCCs

### `rtdb-unit-store`

`artefact_io`, `ephemeral`, `passthrough`, `publication`, `retirement`, and `unit_store` (6-module SCC) implement the passive unit store's object I/O, claim publication, ephemeral custody, and retirement path.
`UnitStore` uses local staging, ephemeral custody, and claims when it seals and publishes objects, while artefact reads, plaintext writes, claim publication, and retirement call back through `UnitStore` for family routing and read admission.
A cut would require separating the local stager from the reserved-read helpers and giving claim, ephemeral, retirement, and plaintext I/O a family-routing surface independent of the sealed-unit store.
The former `cache`/`cache_budget`/`decoded_page` and `birth_records`/`lineage` cycles have been eliminated (`DecodedLease` sits in `decoded_page`; birth-record reads and `Origin` sit in `birth_origin`).

### `rtdb-cell`

The remaining 12-module cycle joins `agent`, `cut_views`, `databases`, `decide`, `disposal`, `handoff`, `head_access`, `lifecycle`, `maintenance`, `peer`, `pool_reads`, and `residency` in the serving node's dispatch of admitted peer requests, lifecycle acts, and durable timer work.
`Agent` assembles the node's due executor, residency manager, and lifecycle desk and uses peer dispatch for remote writers, while the due executor calls the agent's `Mover` to find and reach the writer that can carry out an already claimed job.
The peer listener's node handler admits sessions through `Agent` and runs requests against the same writer, lifecycle, and residency state.
A cut requires a node composition boundary that owns authenticated request admission and assembles the peer and due endpoints over writer-job dispatch whose inputs include the claimed job and resolved writer.
The former `floor_evidence`/`head_evidence`/`seal_history` evidence cycle has been eliminated by extracting `StoredSealHistory` into `stored_seal_history`.

### `rtdb-sql`

The remaining 5-module binder cycle joins `bind`, `control`, `expression`, `subquery`, and `window` (peeled down from 11 modules after moving shared error/identifier constructors to `errors`, moving `PlanningReport::aggregate_notices` to `expression`, and moving `ParsedStatement::bind`/`bind_in` and syntax helpers so `column_bindings`, `literal_admission`, `parse`, `plan_ids`, `planning_diagnostic`, and `types` sit cleanly below the binder core).
`bind` drives statement and control binding, while `expression`, `subquery`, and `window` mutually recurse across scalar expressions, correlated subqueries, and window definitions.
A cut requires a shared binder-context port trait below `expression`, `subquery`, `window`, and `control`.

### `rtdb-fold-persisted`

`catalog`, `census`, `durable_roots`, `erasure`, `expiry_entries`, `head`, `head_extension`, `history`, `index`, `live`, `meta`, `persisted`, `read`, `sections`, `snapshot`, `typed_columns`, and `unread_cell` (17-module SCC) cooperate to open, advance, and read an authenticated database head.
Catalog opening constructs the head from a durable root and the schema inventory, while the head and its history registers apply catalog changes and rebuild census from the same persisted rows that support reads.
A cut would require root and checkpoint admission to produce an independently opened catalog and register image, and census reconstruction and index repair to consume captured row sources independently of the assembled head.
