# What RTDB's own public surface can reach

This file explains the exclusions in `census-scope.json` and the rows of `census-reach.tsv`.
The surface is what RTDB itself ships: its programs, their listeners, the embedded store and the C library.
It is source reading and text scans. Nothing was built, run or proved for it.

Figures and line numbers here and in `census-reach.tsv` are for RTDB `fb30d07c21`, unless a line says otherwise.
The measurements predate `rtdb-embedded`, which has no row.
The embedded store switched to the shared transaction fold in `317f8b8f67a`.
The reach figures for the removed private store do not describe that fold.
In `census-scope.json`, the line numbers of the six entries that "Exclusions that RTDB's source does not settle" covers are for `9133e60c0e`.

A module that is compiled into a shipped program and has no known caller stays in scope.
So does every listener that a node opens by default, because an attacker can call it.
A module is excluded when a Cargo edge or a `cfg` line keeps it from running.
Two groups are excluded on weaker grounds, a deployment choice and a conflict with RTDB's own list of artifacts: see "Exclusions that RTDB's source does not settle".

## Programs RTDB ships

`tools/crate-graph/production_features.py` names the artifacts in `PRODUCTION_ROOTS` (read at `9133e60c0e`): `rtdb-cli`, `rtdb-ffi`, `rtdb-embedded` and `rtdb-identity-issuer`.

| Program | What runs | Evidence |
| --- | --- | --- |
| `rtdb run` | control, ingress, node, worker and follower processes; a local process that joins control and node | `aws/terraform/rtdb-cell/main.tf:140`, `rust/crates/deploy/src/config.rs:41` |
| `rtdb` operator verbs | `admin` and the other subcommands | `rust/crates/cli/src/main.rs` |
| `rtdb-identity-issuer` | the issuance function | `aws/terraform/rtdb-cell/identity.tf` |
| Embedded store | `rtdb-embedded` opens the local log and serves it through the shared transaction fold | `rust/crates/embedded/src/session.rs` calls `Standalone::open_local`, `database.rs` opens or creates `Local`, and `engine.rs` holds `TransactState` |
| C library | `rtdb-ffi`, which also opens the embedded store | `rust/crates/ffi/Cargo.toml:23` at `9133e60c0e` |

A node also runs work no client asks for: admission, the served log, recovery and region recovery, membership, timers and due rows, seats and handoff, collection, disposal, erasure, compaction on workers, caches and metrics export.
`rust/crates/host/src/process.rs` starts it, and all of it is in scope.

## Listeners

| Surface | State in a node by RTDB's defaults | In scope |
| --- | --- | --- |
| `rtdb.data.v1`, `rtdb.cell.v1`, `rtdb.operator.v1`, `rtdb.admin.v1`, maintenance and peer protocols | open | yes |
| Flight SQL | open: `rust/crates/host-config/src/config/mod.rs:416` turns it on when the setting is absent, and `aws/terraform/rtdb-pool/main.tf` sets none | yes |
| `rtdb.v1` (SQL over gRPC) | open: `rust/crates/host/src/runtime.rs:341` registers it with no setting | yes |
| pgwire | open: `rust/crates/deploy/src/config.rs:138` serves it unless `process.node.pgwire` is `off` | no: a deployment choice, see below |

SQL is therefore in scope.

## Totals

Lines are Rust under `rust/crates` that are neither blank, comment nor test code.
The acceptance and conformance suites are outside both totals, as they were before.

| | Code lines | Raw lines |
| --- | ---: | ---: |
| Before | 548,236 | 648,366 |
| After | 531,628 | 629,853 |
| After, if SQL is also closed | 437,050 | 524,930 |

On that commit the census goes from 4,518 of 42,170 items covered (10.71%) to 4,445 of 41,090 (10.82%).
No proof was added. The 73 covered items that left were in excluded files.

## Exclusions

| Excluded | Code lines | Why |
| --- | ---: | --- |
| `pgwire`, `pgwire/src/codec/transit` | 6,536 | a deployment choice: `process.node.pgwire: off`. Only pgwire uses the Transit codec outside tests |
| `azure`, `gcs`, `deploy/src/providers/object_token.rs` | 3,439 | a deployment choice: the cell module states S3 objects |
| `ffi` | 2,515 | no crate depends on it, and `rust/release/Dockerfile` builds `rtdb-cli` |
| 15 test-support files | 4,118 | compiled only under a test feature that no production root enables |

`census-scope.json` gives the file and line for each one.

### Exclusions that RTDB's source does not settle

- **`pgwire` and `pgwire/src/codec/transit` rest on a deployment choice only.**
  RTDB serves pgwire by default: the enum default is `Served`, and `aws/terraform/rtdb-pool/variables.tf` defaults to `served`.
  The exclusion holds only for a deployment that sets `process.node.pgwire` to `off`.
  There `deploy/src/config.rs:417` and `host/src/follower.rs:183` build no service, and the client front never chooses its ALPN (`cell-ingress/src/front.rs:27`).
  By RTDB's own defaults, both crates belong in scope.
- **`azure`, `gcs` and `object_token.rs` rest on a deployment choice only.**
  `CloudObjects` has no default, and both variants are compiled into the shipped binary.
  RTDB's one cell module, `aws/terraform/rtdb-cell/main.tf:51`, states S3. A cell on Azure or GCS puts them back in scope.
- **`ffi` conflicts with RTDB's list of artifacts.**
  No crate depends on it and the release image does not contain it, but `PRODUCTION_ROOTS` names it as shipped.

The exclusions are unchanged here. Each needs a decision: accept the deployment choice as the scope of the census, or put the crates back.

## Reading `census-reach.tsv`

There is one row per crate, and one per top-level module for the fourteen large crates.
`path`, `unit` and `tier` mean what they mean in `census.tsv`.

- `reach` is `reachable`, `sql` (open, but only through Flight SQL or `rtdb.v1`), `closed`, `tool` or `test`.
- `pct_without_sql` is the share of function lines a name-based scan still reaches with SQL removed.
- `unreached_fn_lines` counts function lines that scan does not reach at all.

The last two columns are hints and exclude nothing.
The scan follows names, so it can miss a call as well as invent one.

## Surfaces that could be closed

| Change | Code lines that leave scope |
| --- | ---: |
| Turn Flight SQL off in the pools and stop registering `rtdb.v1`. A SQL client must first read through typed reads. | 94,578 |
| Compile pgwire and the Transit codec out of the shipped binary | 6,536, already excluded |
| Compile Azure and GCS out of the shipped binary | 3,439, already excluded |
| Refuse `analytical` mode in hosted configuration | 569, of which 321 are in the SQL figure |
| Refuse the Parquet cold tier in hosted configuration | about 3,900 |

Until the first change, SQL is about 18% of what must be proved.
Until the next two, those exclusions rest on configuration and not on the binary.

## Code that looks unused

Outside the test-support part of `effects`, 891 functions (8,131 raw lines) are not reached by the scan and are named nowhere in other RTDB production code.
A consumer outside this repository may still call a public one.
Most are still named by their own tests, which would go with them.
Of these, 217 functions (1,618 lines) appear nowhere but their own definition.
Each needs a compiler check before deletion, and they stay in scope until deleted.

| Function | Raw lines |
| --- | ---: |
| `cell/src/handoff.rs` `activate_after_fence` (named in `TRACE.md` and `spec/log.allium`) | 112 |
| `typed/src/query/equijoin.rs` `fold_into` | 68 |

The scan also listed `split_event_file` (78 lines), which is gone at `9133e60c0e`.

## Unsure, and kept in scope

- **Cold tier.** The host setting defaults to off, but `maintenance/src/merge.rs` defaults its own policy to on and `maintenance/src/jobs.rs` passes that default.
- **Analytical reader.** No Terraform here selects it, but a cell account's free-form node configuration secret could.
- **Shared code only SQL seems to use.** The scan finds about 5,700 function lines in `columnar`, `value`, `format`, `fold-persisted` and others. They are not in the SQL figure.
- **`effects/src/deterministic.rs` and `buggify.rs`.** They are mostly test code, but their modules are not gated.
