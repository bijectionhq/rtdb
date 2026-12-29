# Module cycles

`tools/crate-graph/cyclegate.py` checks production top-level module cycles in every workspace library, both directly and through `check.py`.
`tools/crate-graph/module-cycles.allow` lists each remaining strongly connected component of two or more modules on its own line, sorted by crate and then module names.
When a component disappears, delete its line in the same commit.
When it shrinks or splits, list only the remaining components.
The gate compares the file with the source and rejects any component outside a single prior allowance in `HEAD` or `origin/main` when those baselines exist.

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
- `rtdb-columnar`: `ApplyOuterSpans`, `NullableSpanRuns`, and `ApplyRowSelection` port traits live in `batch`; unbounded convenience wrappers live in `values_funded`, `build_struct_array` lives in `schema`, `held_type` lives in `parts`, `FundedBatch::{interleave_distinct_rows, select}` live in `kernel`, `FundedBatch::rows_only` lives in `rows_only`, `execution_field_type`/`read_execution_value`/`read_execution_value_as`/`pack_runs` live in `values`, `bit_run` lives at crate root (re-exported from `builders`), and `scalar_layout` lives in leaf `scalar_layout` — zero top-level and zero peer production module cycles (`[6, 2] → 0` peer; `[16] → [5, 2, 2] → 0` top-level).
- `rtdb-writer`: generic `Append<D>` and `bind_settled` live in `submitted` below `speculation` and `pipeline`; internally `Accepted` lives in `pipeline::writer::stages`, `registered` lives in `pipeline`, `birth_evidence_missing` lives in `errors`, `pipeline::quarantine` imports `Health` from `pipeline::seat::phase`, and `not_seat`/`order_error`/`records_kept` live in leaf `pipeline::errors` — zero top-level and zero peer production module cycles (`[5] → 0`).

## Remaining top-level mega-SCCs

### `rtdb-unit-store`

Peer module cycles have been eliminated completely (`6 → 1` and `lineage` `2 → 1`, zero peer SCCs):
`UploadClaimer` decouples `unit_store` from `publication::UploadTag`, `UnitStore::sealing`/`LineageStore::publication` live in `publication`, `UnitStore::ephemeral_custody` lives in `ephemeral`, `UnitStore::cas_backoff` lives in `passthrough`, `unit_store` calls `retirement::permanent::mutation` directly, and `FenceIdentity`/`FencePhase`/`HeldUnits`/`FenceInstance` live in `lineage::fence_types` below `lineage::fork_fence` and `lineage::unconfirmed_holds`.
At the top-level coarse grouping, `artefact_io`, `ephemeral`, `passthrough`, `publication`, `retirement`, and `unit_store` still form a 6-module top-level SCC only via leaf Verus/staging submodules (`artefact_io::staging`, `publication::writer_kind`, `retirement::permanent`) that sit underneath `unit_store` while sibling submodules (`artefact_io::input`, `publication`, `retirement`) sit above `unit_store`.
The former `cache`/`cache_budget`/`decoded_page` and `birth_records`/`lineage` cycles have been eliminated (`DecodedLease` sits in `decoded_page`; birth-record reads and `Origin` sit in `birth_origin`).

### `rtdb-session`

The former `shared_plans`/`shared_plan_entries` cycle has been eliminated (`2 → 1`, zero SCCs at both top-level and peer level) by moving `SharedPlanKey` into `shared_plan_key`.
Extracting `StatementRead` and `MaterializedDelivery` into `delivery` severed `restart -> statement_read` and `serving::multi -> statement_read` (`23 → 14`).
Extracting `SessionControl`/`ControlKind`/`control_schema` into a leaf of its own, moving `StatementSyntax::prepare` into `statement_read`, extracting `StatementAdmission`/`ReadCpuAllowance` into leaf `statement_admission`, extracting `SessionPlacement`/`CommitKey` into `placement`, moving `Node::session` into `connection::attached_connection`, extracting `QueryBasis`/`unindexed_tx` into leaf `query_basis`, and extracting `PlacedWrite`/`Staged` into leaf `staged_write` eliminates all remaining peer SCCs (`14 → 3 → 0`).
The top-level cycle has been eliminated too (`17 → 1`, zero SCCs), because what lay in `connection` for the modules below it now stands on its own.
`caller`, `attached_session`, `session_control`, `placement` and `query_basis` lie below `session`, and `session_write` holds the staged, placed and retried writes that both `session` and `connection` use.
The `Writer` port lives in `serving`, which implements it, and `InteractiveConflicts` in `node_runtime`, which owns the count.
`statement_read_step` lies below `delivery`, and `engine_snapshot` below `node_runtime`.

### `rtdb-cell`

The former 5-module `maintenance::due_*` peer cycle has been eliminated (`5 → 1`, zero SCCs): `MaintenanceWork` lives in leaf `maintenance::due_types`, `LocalTimerNotices`/`Subscription`/`DatabaseDue` live in `maintenance::due_queue` below `asked_dues`, `due_store`, `database_dues`, and `due_runner`.
Moving `HostLifecycleRead` into the leaf `peer::node::lifecycle_read`, where only `peer::node` can mint it, and injecting the `PeerNode` trait into `peer::node::NodeHandler` detached `peer::node` and `agent` (`29 → 24`).
Moving `Seats::replacement_root` into `lifecycle::region_recovery::root`, moving `Created` and `left_this_pool` into `lifecycle::acts`, moving `SealedHold` into `cut_views`, extracting `observed_line` into a leaf, moving `waits_for_counters` into `lifecycle::pool_heads`, moving `RetireOutcome` into `lifecycle::acts`, extracting `Handed`/`Looked`/`KeptLook`/`Rolled`/`Reopening`/`seat_refused`/`equivocation_evidence` into leaf `lifecycle::seat_types`, extracting `ReplacementBirth`/`ReplacementRoot`/`BornReplacement`/`ReleaseOrder` into leaf `lifecycle::region_recovery::types`, extracting `PartnerRequest`/`PartnerAnswer` wire messages into leaf `lifecycle::region_recovery::messages`, and extracting `TAKEOVER_WITHIN`/`QUESTIONS_AT_ONCE`/`KeySeat` into leaf `agent::seat_watch_types` eliminates all remaining peer SCCs (`24 → [8, 8] → 0`; `11`-module top-level SCC).
Six modules then left the top-level cycle (`11 → 5`).
`tenure` and `observed_line` stand at the crate root, below `handoff`, `residency`, `head_access` and `lifecycle`.
`pool_ceiling` says what a capability covers for `pool_reads` and `control`, and `pool_reads` takes `ControlRecords` alone.
`databases` takes `Registers` and the due reporter that the host builds.
`residency` owns its `Deadlines`, and `act_begun` holds the mark that its turns set.
The host hands the agent the `EndedDisposal` port of `maintenance::executor`, which `disposal` implements.
On the current graph, extracting `Stage` from lifecycle succession removes the edge from observations to lifecycle (`15 → 5`).
The serving, idle-owner and family-maintenance ports leave `agent` responsible for wiring the node and retaining each writer hold through dispatch.
The remaining cycle joins `decide`, `lifecycle`, `maintenance` and `peer` (`5 → 4`).
The former `floor_evidence`/`head_evidence`/`seal_history` evidence cycle has been eliminated by extracting `StoredSealHistory` into `stored_seal_history`.

### `rtdb-fold-persisted`

Both 2-module peer SCCs have been eliminated (`live::install <-> live::relation` `2 → 1` by moving Verus spec `flat` into `live::install`, and `catalog::pages::series <-> persisted::timeseries_store::values` `2 → 1` by moving `ValueDelta` into `catalog::pages::series`).
Hoisting `ROOT_PAGE_BYTES` into `catalog::pages::root` cut `catalog::pages::root -> catalog::roots`, and extracting pure SQL target/text-section helpers (`begun_text_sections`, `ended_text_sections`, `targets`, `maintained_targets`, `maintained_kind`) into `index::sql_targets` cut `history -> index::sql` (`46 → 45`).
Extracting `DefinedColumns`/`DefinedVersion`/`DefinitionHistory`/`DefinitionMemo` into leaf `definition_memo`, moving `Snapshot::records_transaction` into `persisted::batch_times`, extracting `root` into leaf `root_ref` and `base_inventory`/`DbHead::{with_set_globals, with_owner_counter_edit}` into `catalog::inventory`, switching `catalog::pages::section_sizes` to `crate::schemas::*_NAME` constants, moving `batch_written_at` into `persisted::open_basis`, moving `masks` into `head` (re-exported from `read`), moving `impl TransactionBuffer<Snapshot>` into `snapshot::snapshot`, moving `impl Register<IndexHead> for CensusHostRegister` into `history`, extracting `CacheKey` and `PageNames` into leaves `catalog::pages::{cache_key, page_names}`, extracting `Restore` into leaf `history::restore_record`, moving `Lineage::{heritable_undone, heritable_restore, receipt_undone, may_hold_undone}` into `history::restore` (using `super::invalid`), and moving `HeldScope` into `history::retention` eliminates all remaining peer SCCs (`45 → [6, 4, 3, 2, 2, 2] → 0`; `16`-module top-level SCC).
Seven modules then left the top-level cycle (`16 → 9`).
`header_range`, `expiry_deadline`, `folded_fields`, `named_cut`, `witness` and `root_ref` stand at the crate root, below `erasure`, `expiry_entries`, `sections` and `durable_roots`.
`RowSource::whole_row` calls `unread_cell`, which names no live row.
`index` states what it asks of an admitted read in `CapturedOwner`, which `read::Partition` implements, and `catalog::placed` refuses a placed head for both.
`head_extension` is not cut but nested: its trait names `DbHead`, so it is a module of `catalog` now.
`history::snapshot_refusal` cut the last peer cycle, among `erasure`, `snapshots`, `table_versions` and `text_epochs`.
Table declarations and the group-count table identity free `census` (`9 → 8`).
Section coverage decisions and immutable point-route evidence free `live` (`8 → 7`).
The series register reads value pages through a reader and allocates their references through `PageNames`.
With SQL targets below history, cap settlement on the head and test admission outside history, `snapshot` leaves the cycle.
The remaining cycles are `catalog`, `head`, `index`, `persisted` and separately `history`, `meta` (`7 → 4 + 2`).
A cut would require root and checkpoint admission to produce an independently opened catalog and register image, and census reconstruction and index repair to consume captured row sources independently of the assembled head.
