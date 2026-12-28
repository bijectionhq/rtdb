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
- `rtdb-sql`: `BoundWindow`, `ExpressionAttachment`, `ExpressionInput`, `DeferredExpressionInput`, `ExpressionScope`, `SubqueryValue`, `aggregate_relation`, and `negated_operator` live in `attachment` below `expression`, `subquery`, `window`, and `bind`; `ordinal` lives in `types`; `validate_in_list_item`/`contains_subquery` live in `subquery`; and `control::bind_control_expressions` accepts a binder closure while `parse_control_in`/`parse_admitted_control_in`/`ParsedControl::bind` live in `bind` — zero top-level and zero peer production module cycles.
- `rtdb-tx`: `arm_commitment`/`commitments` live in `family::request::recorded` below `adapter`; `DueRoom`/`UncountedRows`/helpers and `least_read` sit below `index_derive` and `transact`; and `TransactState` staged-replay adapters and `encode_decided` live in `replay` above `transact` and `log_entry`.
- `rtdb-writer`: generic `Append<D>` and `bind_settled` live in `submitted` below `speculation` and `pipeline`; internally `Accepted` lives in `pipeline::writer::stages` (collapsing `pipeline::writer` `4 → 1`, zero SCCs), `registered` lives in `pipeline`, `birth_evidence_missing` lives in `errors`, and `pipeline::quarantine` imports `Health` from the `pipeline::seat::phase` leaf (shrinking `pipeline` peer SCC `11 → 5`).

## Remaining top-level mega-SCCs

### `rtdb-columnar`

Top-level SCCs dropped from `[19, 3]` to `[16]` and peer SCCs from `[14, 3]` to `[6, 2]`:
`ApplyOuterSpans`, `NullableSpanRuns`, and `ApplyRowSelection` port traits in `batch` decouple `batch` from `apply` and `spans` (collapsing `{apply, batch, spans}` `3 → 1`, zero SCCs at both top-level and peer level); the unbounded convenience wrappers (`build_array`, `build_array_refs`, `copy_array`, `copy_array_refs`, `copy_evaluated_cells`, `pack_runs`) live in `values_funded`, `build_struct_array` lives in `schema`, and `held_type` lives in `parts` (shrinking the `values` peer SCC `14 → [6, 2]`).

### `rtdb-unit-store`

Peer module cycles have been eliminated completely (`6 → 1` and `lineage` `2 → 1`, zero peer SCCs):
`UploadClaimer` decouples `unit_store` from `publication::UploadTag`, `UnitStore::sealing`/`LineageStore::publication` live in `publication`, `UnitStore::ephemeral_custody` lives in `ephemeral`, `UnitStore::cas_backoff` lives in `passthrough`, `unit_store` calls `retirement::permanent::mutation` directly, and `FenceIdentity`/`FencePhase`/`HeldUnits`/`FenceInstance` live in `lineage::fence_types` below `lineage::fork_fence` and `lineage::unconfirmed_holds`.
At the top-level coarse grouping, `artefact_io`, `ephemeral`, `passthrough`, `publication`, `retirement`, and `unit_store` still form a 6-module top-level SCC only via leaf Verus/staging submodules (`artefact_io::staging`, `publication::writer_kind`, `retirement::permanent`) that sit underneath `unit_store` while sibling submodules (`artefact_io::input`, `publication`, `retirement`) sit above `unit_store`.
The former `cache`/`cache_budget`/`decoded_page` and `birth_records`/`lineage` cycles have been eliminated (`DecodedLease` sits in `decoded_page`; birth-record reads and `Origin` sit in `birth_origin`).

### `rtdb-session`

The former `shared_plans`/`shared_plan_entries` cycle has been eliminated (`2 → 1`, zero SCCs at both top-level and peer level) by moving `SharedPlanKey` into `shared_plan_key`.
Extracting `StatementRead` and `MaterializedDelivery` into `delivery` severs `restart -> statement_read` and `serving::multi -> statement_read`, shrinking the main peer SCC from `23 → 14` (`17`-module top-level SCC).

### `rtdb-cell`

The former 5-module `maintenance::due_*` peer cycle has been eliminated (`5 → 1`, zero SCCs): `MaintenanceWork` lives in leaf `maintenance::due_types`, `LocalTimerNotices`/`Subscription`/`DatabaseDue` live in `maintenance::due_queue` below `asked_dues`, `due_store`, `database_dues`, and `due_runner`.
Moving `HostLifecycleRead` out of `peer::node` into `lifecycle::ports` and injecting the `PeerNode` trait into `peer::node::NodeHandler` detaches `peer::node` and `agent` from the core peer SCC (`29 → 24`, remaining 12-module top-level SCC).
The remaining top-level cycle joins `agent`, `cut_views`, `databases`, `decide`, `disposal`, `handoff`, `head_access`, `lifecycle`, `maintenance`, `peer`, `pool_reads`, and `residency` in the serving node's dispatch of admitted peer requests, lifecycle acts, and durable timer work.
`Agent` assembles the node's due executor, residency manager, and lifecycle desk and uses peer dispatch for remote writers, while the due executor calls the agent's `Mover` to find and reach the writer that can carry out an already claimed job.
A cut requires a node composition boundary that owns authenticated request admission and assembles the peer and due endpoints over writer-job dispatch whose inputs include the claimed job and resolved writer.
The former `floor_evidence`/`head_evidence`/`seal_history` evidence cycle has been eliminated by extracting `StoredSealHistory` into `stored_seal_history`.

### `rtdb-fold-persisted`

Both 2-module peer SCCs have been eliminated (`live::install <-> live::relation` `2 → 1` by moving Verus spec `flat` into `live::install`, and `catalog::pages::series <-> persisted::timeseries_store::values` `2 → 1` by moving `ValueDelta` into `catalog::pages::series`).
Hoisting `ROOT_PAGE_BYTES` into `catalog::pages::root` cuts `catalog::pages::root -> catalog::roots`, and extracting pure SQL target/text-section helpers (`begun_text_sections`, `ended_text_sections`, `targets`, `maintained_targets`, `maintained_kind`) into `index::sql_targets` cuts `history -> index::sql`, shrinking the main peer SCC `46 → 45` (`17`-module top-level SCC).
`catalog`, `census`, `durable_roots`, `erasure`, `expiry_entries`, `head`, `head_extension`, `history`, `index`, `live`, `meta`, `persisted`, `read`, `sections`, `snapshot`, `typed_columns`, and `unread_cell` still cooperate to open, advance, and read an authenticated database head.
A cut would require root and checkpoint admission to produce an independently opened catalog and register image, and census reconstruction and index repair to consume captured row sources independently of the assembled head.
