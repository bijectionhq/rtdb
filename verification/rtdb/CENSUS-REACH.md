# What a served Bijection database can reach

This file explains the exclusions in `census-scope.json` and the rows of `census-reach.tsv`.
It is source reading and text scans at RTDB `fb30d07c21` and Bijection `01225e691f`.
Nothing was built, run or proved for it.
Line numbers and totals here and in `census-reach.tsv` are for that commit. `census-scope.json` and the census tables were brought up to date when this landed.

A module is excluded only when a Cargo edge, a deployment setting or a `cfg` line keeps it from running.
A module that is compiled in and has no known Bijection caller stays in scope.
So does every listener that is open in a deployed node, because an attacker can call it.

## Programs Bijection deploys

| Program | What runs | Evidence |
| --- | --- | --- |
| `rtdb run` | control, ingress, node, worker and follower processes; a local process that joins control and node | `aws/terraform/rtdb-cell/main.tf:140`, `rust/crates/deploy/src/config.rs:41` |
| `rtdb` operator verbs | `admin` and the other subcommands | `rust/crates/cli/src/main.rs`, Bijection `packages/cli-support/go/localruntime/rtdb_managed.go:649` |
| `rtdb-identity-issuer` | the issuance function | `aws/terraform/rtdb-cell/identity.tf` |
| Embedded store | `rtdb-typed-memory` inside `bijection-server --store colocated` (durable) and `bijection-cell` (ephemeral) | Bijection `services/server/src/standalone/routes/colocated.rs:77`, `services/cell/src/lib.rs:35` |

A node also runs work no client asks for: admission, the served log, recovery and region recovery, membership, timers and due rows, seats and handoff, collection, disposal, erasure, compaction on workers, caches and metrics export.
`rust/crates/host/src/process.rs` starts it, and all of it is in scope.

## Listeners

| Surface | State in a cloud node | Bijection caller |
| --- | --- | --- |
| `rtdb.data.v1`, `rtdb.cell.v1`, `rtdb.operator.v1`, `rtdb.admin.v1`, maintenance and peer protocols | open | yes, for most methods; the others stay in scope |
| Flight SQL | open: `rust/crates/host/src/config/mod.rs:416` turns it on when the setting is absent, and `aws/terraform/rtdb-pool/main.tf` sets none | the lakehouse gateway, `external/lakehouse/lakehouse_gateway/src/rtdb_flight.rs:1144` |
| `rtdb.v1` (SQL over gRPC) | open: `rust/crates/host/src/runtime.rs:341` registers it with no setting | none found |
| pgwire | closed: Bijection's `store-pool/rtdb-module.tf.json:10` sets it off | none; `bijection dev --sql-ports` opens it on loopback |

SQL is therefore in scope today.

## Totals

Lines are Rust under `rust/crates` that are neither blank, comment nor test code.
The acceptance and conformance suites are outside both totals, as they were before.

| | Code lines | Raw lines |
| --- | ---: | ---: |
| Before | 548,236 | 648,366 |
| After | 531,628 | 629,853 |
| After, if the owner also closes SQL | 437,050 | 524,930 |

On that commit the census goes from 4,518 of 42,170 items covered (10.71%) to 4,445 of 41,090 (10.82%).
No proof was added. The 73 covered items that left were in excluded files.

## Exclusions

| Excluded | Code lines | Why |
| --- | ---: | --- |
| `pgwire`, `xtdb-wire` | 6,536 | pgwire is off, and only pgwire uses the Transit codec outside tests |
| `azure`, `gcs`, `deploy/src/providers/object_token.rs` | 3,439 | the cell states S3 objects |
| `ffi` | 2,515 | C embedding library that nothing deployed links |
| 15 test-support files | 4,118 | compiled only under a test feature that no production root enables |

`census-scope.json` gives the file and line for each one.
An exclusion ends when its setting changes: turning pgwire on, or a cell on Azure or GCS, puts those crates back in scope.

## Reading `census-reach.tsv`

There is one row per crate, and one per top-level module for the fourteen large crates.
`path`, `unit` and `tier` mean what they mean in `census.tsv`.

- `reach` is `reachable`, `sql` (open, but only through Flight SQL or `rtdb.v1`), `closed`, `tool` or `test`.
- `pct_without_sql` is the share of function lines a name-based scan still reaches with SQL removed.
- `unreached_fn_lines` counts function lines that scan does not reach at all.

The last two columns are hints and exclude nothing.
The scan follows names, so it can miss a call as well as invent one.

## Surfaces the owner could close

| Change | Code lines that leave scope |
| --- | ---: |
| Turn Flight SQL off in the pools and stop registering `rtdb.v1`. The lakehouse gateway must first read through typed reads. | 94,578 |
| Compile pgwire and the Transit codec out of the shipped binary | 6,536, already excluded |
| Compile Azure and GCS out of the shipped binary | 3,439, already excluded |
| Refuse `analytical` mode in hosted configuration | 569, of which 321 are in the SQL figure |
| Refuse the Parquet cold tier in hosted configuration | about 3,900 |

Until the first change, SQL is about 18% of what must be proved.
Until the next two, the exclusions rest on configuration and not on the binary.

## Code that looks unused

Outside the test-support part of `effects`, 891 functions (8,131 raw lines) are not reached by the scan and are named nowhere in Bijection's Rust or in other RTDB production code.
Most are still named by their own tests, which would go with them.
Of these, 217 functions (1,618 lines) appear nowhere but their own definition.
Each needs a compiler check before deletion, and they stay in scope until deleted.

| Function | Raw lines |
| --- | ---: |
| `database/src/serving.rs` `columnar_submit_to_event_batch` | 291 |
| `maintenance/src/unit_purge.rs` `publish_parquet_row_group_patch`, `plan_row_group_patch` | 203 |
| `query-scan/src/coverage.rs` `plan_scan_coverage`, `build_index_only_project_batch` | 123 |
| `cell/src/handoff.rs` `activate_after_fence` (named in `TRACE.md` and `spec/log.allium`) | 112 |
| `fold-persisted/src/persisted/timeseries_store.rs` `retract_range`, `retract_batch` | 109 |
| `index/src/coverage.rs` `collect_late_materialize_handles`, `execute_project` | 106 |
| `format/src/ipc/write.rs` `split_event_file` | 78 |
| `typed/src/query/equijoin.rs` `fold_into` | 68 |

The `ffi` crate (2,515 code lines) is also unused by Bijection. RTDB's own embedding users would lose it.

## Unsure, and kept in scope

- **Cold tier.** The host setting defaults to off, but `maintenance/src/merge.rs` defaults its own policy to on and `maintenance/src/jobs.rs` passes that default.
- **Analytical reader.** No Bijection Terraform selects it, but a cell account's free-form node configuration secret could.
- **Shared code only SQL seems to use.** The scan finds about 5,700 function lines in `columnar`, `value`, `format`, `fold-persisted` and others. They are not in the SQL figure.
- **`effects/src/deterministic.rs` and `buggify.rs`.** They are mostly test code, but their modules are not gated.
