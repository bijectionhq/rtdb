# Control-plane cutover

This note records the hard cutover of RTDB's control plane to the endgame design: Logkeeper `SPEC.md` revision 3 and `CONTRACT.md` revision 2.
Nothing here was built or tested. Verification runs at the end, after the storage cutover (rtdb-3c) lands.

## What landed

Authority belongs to the log alone (R1).
A node holds a database because the keepers admitted its `Writer` claim.
It stops holding when it releases, is fenced, or the log ends.
The following mechanisms are deleted outright, and nothing keeps them alive for compatibility:

- the lease;
- directory records: `DeploymentRecord`, `MemberRecord` and its lease, `WriterAssignment` and `WriterHandoffPin`;
- the activation authority and shards, and `HOSTED_WRITER_LEASE`;
- the root-stream binder;
- the control RPC (`ControlKey`) and the cell secret (`CellSecret`, route MACs);
- the gateway roster, the reaper, the controller and the receiver-clock lease;
- the file-backed key vaults: `FileKms` and `rtdb-keystore-file`.

| Spec part | Where it landed |
| --- | --- |
| P1 logs (claim, `release(to)`, `end(dispose)`, `extend`, `head_lin`, `stamp`) | `rtdb-journal-logkeeper` (`Keepers`, `LogHandle`, `HeadLin`) and `rtdb-tenure` (session, `plan` classification) |
| P3 location as a function | `multi/src/candidates.rs` (`rank`, standby, drain successor) |
| P4 table (`name#`, `route#`, `member#`, `worker#`, `due#`) | `rtdb-directory` (`Table`, `FileTable`, `DynamoTable`, `names`) |
| P5 key media | `rtdb-crypt::BucketKeyService` (versionless buckets, multi-Region KMS) |
| P6 identity | `rtdb-identity` (`NodeIdentity`, `Trust`, `Renewal`, issuance function, fake authority) |
| §5.1 activate | `multi/src/agent.rs` (`activate_verdict`, A5 to A9), `relay.rs`, `ingress.rs` |
| §5.5 to §5.6 move, drain, park | `Agent::{release, drain, park}`, `agent/watch.rs` (watchdog, idle, certificate standing) |
| §5.7 to §5.13 name lifecycle | `rtdb-lineage` (pure `plan`) and `multi/src/application/lifecycle.rs` (driven on a pool node) |
| OD-SP10 RT reconciler | `multi/src/reconcile.rs` (`deadlines` and `drill` classes) |
| Peer requests | `multi/src/peer.rs`: mTLS with node certificates, role-checked per request |

### The integration pass

The integration pass made these changes:

- **Node ids.** The contract's `NodeId` is the certificate UUID as a `u128`, not a string. The adapter adds `node_id(rtdb_identity::NodeId)`, `parse_node(&str)` and `node_name(&NodeId)`. Member and route items write the hyphenated UUID, and the agent converts at every boundary.
- **Keepers TLS.** `Keepers::connect` builds Logkeeper's `transport::NodeIdentity` from the node's in-memory chain, key and trust anchors. The new `Trust::root_store()` supplies the anchors. Nothing reads certificate or key paths.
- **Lifecycle over the peer channel.** `peer::Request::Lifecycle(application::Request)` and `peer::Answer::Lifecycle(application::Outcome)` were added. Only the `Reconcile` role may send them. The node's `NodeHandler` answers them through `install::answer`.
- **Node wiring.** `NodeSettings.domain` is the storage domain of the node's pool. `start_node` builds the `Lifecycle` over the agent, the table and the keepers. `rtdb-multi node` takes a new `--domain` flag, and the new `rtdb-multi lifecycle IDENTITY --node ADDR --request JSON` sends one lifecycle request.
- **Reconciler handler.** `LifecycleHandler::resume(&DueKey, &DueItem, &dyn Acts)` now has one signature for both the reconciler and the forwarder.
- **Residences.** `application::{residences, scratch_residences, jobs}` are glue over one storage entry point, `DomainStorage` (listed below).
- **Simulation.** `rtdb-simulation` uses the new `Session`/`Router` API and no longer uses the directory.
- **Deletions:**
  - `rtdb-keystore-file`, the leftover `server/src/multi/activation/held.rs` and `multi/src/deployment.rs`;
  - the `rtdb multi-activation` and `rtdb multi-journal init` commands;
  - the workspace `aws-sdk-dynamodbstreams` dependency;
  - the unused dependencies of `rtdb-multi`;
  - the `FileKms` token test in `rtdb-crypt`.

### The storage adoption pass

This pass adopts the storage names rtdb-3c landed on `main` (holder lane `8c45bf4fe4..cb96929919`):

- **Fork pins.** `Holding::fork` and `Held::fork` return the pin `(at, root)` that `MultiDatabase::fork` returns.
  `NameState::Creating` and `NameState::Restoring` carry an optional `rtdb_directory::Basis {parent, at, root}`.
  A fork finds the root with `retained_root`, records the basis in the `Creating` intent, and only then calls `fork`.
  The drive pins the basis before the child's genesis and again before binding, so a deadline driver that finds the intent after a crash redoes `fork` with the same `at`.
  When the returned pin differs from the recorded basis, or the parent refuses `rtdb/basis-retired` or `rtdb/fork-conflict`, the create aborts, as an orphan create does.
  Restore records the same basis in `Restoring`, and `Step::Successor` forks at `basis.at`, not at `cut`.
- **Abort before effect.** A restore aborts like a create, as long as `end(from)` has not been granted.
  If the `Successor` step's pin is refused (`basis-retired`, `fork-conflict` or a different pin), the driver applies `Restoring{from, to} → Live(from)` (`Finish::Reverted`) as a conditional transition.
  That transition clears the lifecycle item, retires `to` into the lineage and arms `to`'s `dispose`.
  Once `end(from)` is granted the restore is committed and only finishes.
  `restore_nonce` takes the lineage length as its attempt, so a restore retried after a revert derives a new successor.
  Every aborted child gets a `dispose`, which removes the `forks/<child>` marker that the parent's `fork` wrote.
  One race is left for storage: a driver that read the intent before the abort can run `fork` after the child's disposal and write the marker again.
  That marker keeps the parent's root from collection for good. It is a leak, not a safety problem.
  Storage should refuse `fork` for a child that has a `disposed/<child>` tombstone, or `collect` should ignore such markers.
- **`retained_root` stays.** `fork` pins only a root announced exactly at its `at`.
  Only `retained_root` makes that root at the head (it flushes) or finds the newest retained one at or below `cut`.
  It also refuses `rtdb/basis-retired` before any write, which restore step 0 needs because a restore cannot abort once its intent is written.
  Its hold lasts 15 minutes. An intent that records a basis therefore arms its lifecycle item within `BASIS_HOLD`, which is 12 minutes (15 minutes less a 3-minute margin).
- **Who writes `Forked`.** Storage does.
  The parent's `fork(child, at)` writes the domain's `forks/<child>` marker.
  The child's first `DomainStorage::residence` appends `Forked{parent, at, root}` from that marker as the child log's first record, when the log is empty.
  The control plane feeds nothing into the child's genesis.
  It only orders the steps: intent, then `fork`, then genesis, then the first residence after `Live`.
- **Read-only fork children.** `open_from_root` under a tenure refuses `rtdb/fork-writer-unsupported` on a fork child.
  On that refusal, `Agent::install` installs the db's own tenure-less reader (`Residences::scratch`) instead.
  Every write there refuses with the db's `rtdb/no-writer`.
  The node keeps the `Writer` claim, so the child still has one holder.
- **Collection.** The worker's job service drives `DomainStorage::collect()` every 5 minutes, jittered between 0.5 and 1.5 times, cancelled with the job service's token.
  `MemberItem` carries a `role` (`node` or `worker`) that the member writes from its certificate.
  Each worker also writes its entry in its storage domain's roster, `worker#<domain>#<node>`.
  This is a new P4 key class: a member item in the domain's partition (`Table::{query_workers, advertise_worker, withdraw_worker}`).
  The collector is the first worker of the domain's roster by `rank` for the domain (`candidates::collector`), across every worker pool in the domain.
  If the roster has no live worker, nobody collects, and the reconciler's `deadlines` class raises the alarm `rtdb.multi/no-collector` and sets `Alarms::collectorless_domains`. It checks once a minute.
  `candidates::members` returns node members only, so worker members are never activation, ingress, disposal or lifecycle candidates.
  That gate is a load hint only.
  Safety comes from db: since `9eb3faca13`, `collect` merges its candidate ledger and root registries conditionally and re-checks the registered roots before each delete, so concurrent collectors are safe.
- **Configuration.** `node`, `worker` and the reconciler's drill build storage only through `rtdb_server::multi::domain_storage(&NodeConfiguration, &Scope)`.
  That function reads the `storage:` section (`{bucket, prefix, domain, key_service: {primary_bucket, replica_bucket, kms_key_arn}}`).
  Neither has landed on `main` yet.
  The `--domain` and `--domains` flags stay until the configuration carries the domain.
  `reconcile --domains` may stay after that, because one reconciler serves several domains.

## Crate map

| Crate | Role | Depends on (control plane) |
| --- | --- | --- |
| `rtdb-identity` | P6: node key, certificate, trust, renewal standing, issuance | none |
| `rtdb-directory` | P4: the one table, name states and transitions | none |
| `rtdb-tenure` | Writer session, `plan`/`Classification`, the `FencedLog` port | none |
| `rtdb-journal-logkeeper` | P1 adapter: `Keepers`, `LogHandle`, `HeadLin`, proofs | `rtdb-identity`, `rtdb-tenure`, Logkeeper `main` |
| `rtdb-lineage` | `Inc`, nonces, the pure lifecycle `plan` | `rtdb-directory` |
| `rtdb-crypt` | P5 `BucketKeyService` (plus the old `Kms`/`LocalKms` storage still uses) | none |
| `rtdb-multi` | Processes `node`, `worker`, `ingress`, `reconcile`: agent, relay, ingress, reconciler, lifecycle | all of the above, plus `rtdb-db`, `rtdb-node`, `rtdb-server` |
| `rtdb-simulation` | Session splice simulation | `rtdb-multi` |

## Names storage must adopt (rtdb-3c)

The control plane calls storage only through these names.
Those marked *new* do not exist yet.

```rust
// rtdb_db::MultiDatabase
pub async fn park(&mut self) -> Result<Parked>;                       // dev/doc/bounded-holder-cutover.md §6
pub async fn open_from_root(&mut self) -> Result<Pos>;                // §6
pub async fn retained_root(&mut self, at: Option<u64>) -> Result<(u64, rtdb_lineage::Digest)>;   // landed: held 15 min, else rtdb/basis-retired
pub async fn fork(&mut self, child: rtdb_lineage::Inc, at: u64) -> Result<(u64, rtdb_lineage::Digest)>;   // landed: marker + Fork{child, at, root}; rtdb/fork-conflict

// rtdb_db::DomainStorage (landed): one storage domain's objects and keys, rooted at data/<domain>/
pub fn new(domain: DomainId, store: Arc<dyn ObjectStore>, keys: Arc<dyn KeyService>, options: DomainOptions) -> Self;
pub fn domain(&self) -> DomainId;                                                                 // = rtdb_crypt::StorageDomain
pub async fn residence(&self, inc: Uuid, log: LogHandle, epoch: Epoch) -> Result<MultiDatabase>;  // appends a fork child's Forked
pub async fn scratch(&self, inc: Uuid, log: Option<LogHandle>) -> Result<MultiDatabase>;          // never claims or appends
pub async fn dispose(&self, inc: Uuid, log: Option<LogHandle>) -> Result<()>;                     // reachability, idempotent
pub async fn collect(&self) -> Result<Collected>;                                                 // one collector per domain
pub async fn serve_jobs(&self, listener: TcpListener, tls: Arc<rustls::ServerConfig>, cancel: CancellationToken) -> Result<()>;

// rtdb_server::multi (new, not yet landed): reads NodeConfiguration's storage: section
pub async fn domain_storage(configuration: &NodeConfiguration, scope: &rtdb_identity::Scope) -> Result<rtdb_db::DomainStorage>;

// rtdb_node::MultiServing (new accessor)
pub fn database(&self) -> &Arc<tokio::sync::Mutex<MultiDatabase>>;
```

These types are `rtdb_journal_logkeeper::{LogHandle, Epoch}`.
Install refusals must carry `rtdb.fold/install-refused` (deterministic, quarantines) or `rtdb.fold/format-unsupported` (redirects).
The agent also relies on these existing `rtdb_node` and `rtdb_server` items:

- `rtdb_node::Node::{try_reserve_placed_open, attach_multi, detach_local, catalog().detached, memory, cancellation}`;
- `MultiServing::new`, `ReadFence`, `NOT_HELD` and `WORKER_STACK_BYTES`;
- `rtdb_server::{PlacedOptions, ServerDriver::open_placed_application, NodeConfiguration::from_hosted_yaml}`.

`ApplicationPlacement.directory_epoch` now carries the tenure epoch, so storage may rename it.

### Deleted names that survive in storage crates

These were not edited. Each listed file still uses the named mechanism, and rtdb-3c's cutover removes it:

- **rtdb-db:**
  - `placement.rs` (`WriterAssignment`, `Rendezvous`, `Assigned`) and its re-export in `lib.rs`;
  - in `multi.rs`: `tick` and `next_deadline` over `&dyn WriterAssignment`, the `Lease`/`candidate` fields, and `MultiDatabase::new(Arc<dyn Journal>, Kms)`;
  - `change_writer_grant`/`GrantChange` in `multi/ordered_writer.rs` and `journal.rs`;
  - the `Repointed` assignment in `multi/tests.rs`;
  - `rtdb_lineage::{ApplicationStream, SignedApplicationCut, HandoffFence, SignedInstallationAnchor}` in `multi.rs`, `multi/handoff.rs`, `multi/retirement.rs`, `replay.rs`, `backup*`;
  - the old `Directory`/`MemoryDirectory` in `multi/tests/dst/checkpoint_handoff.rs`.
- **rtdb-node:** `multi_serving.rs` `tick`, `tick_starting_writer` and `next_deadline` over `&dyn rtdb_db::WriterAssignment`.
- **rtdb-replication:**
  - `driver/kafka_fold.rs` tests use `Guard::None`, `Plan::Claim{guard, expect}` and `Effect::Claim{epoch, guard}`. They should become `Plan::Claim` and `Effect::Claim{epoch}`.
  - `driver/writer_session.rs` must adopt the tenure port: `release(epoch, to)`, `head_lin -> HeadView`, and `Plan::{Claim, Release{to, retire}}`.
- **rtdb-server (storage paths):**
  - `multi.rs`: the development Multi runtime, which still uses `WriterAssignment`, `FileKms`, `rtdb_stream_journal::{Identity, reference}` and `admin_client`;
  - `config/journal.rs`: `JournalBinding`, `JournalTrustAnchor` and the root-stream text;
  - `FileKms` in `resources.rs`, `standalone.rs` and `main.rs`;
  - `portable_backup/*`;
  - the receiver clock in `config/receiver_clock*` and `runtime.rs`. Signed time is now `Keepers::stamp`.
- **rtdb-flight-sql:** `FileKms` in `v1/original_family_landing/vault.rs`, the receiver-clock uses, and the `DeploymentAdmin` service behind `rtdb admin`. The `rtdb admin` command is kept until that service goes.
- **rtdb-store:** `FileKms` in `replica_binding.rs`, the replicated vault. It moves to `BucketKeyService`.

## Known compile risks

1. **Logkeeper pin.** `journal-contract`, `journal-history` and `logkeeper` are pinned to `branch = "main"`. Logkeeper `origin/main` does not yet carry `CONTRACT.md` revision 2:
   - `NodeId`, `View.{holder_node, released, released_to, writer_scope}`;
   - `Placement`/`extend`, `end(dispose)`, `release(to)` and `JournalError::Unauthorized`;
   - `GenesisSpec` scopes.

   Revision 2 exists only in the local Logkeeper worktree, so the adapter does not compile until it is pushed.
2. **Logkeeper names the adapter assumes:**
   - `stream::writer::Keepers::{connect, stamp}`;
   - `stream::transport::NodeIdentity::new(chain, key, RootCertStore)`;
   - `stream::testing::next::{Cluster, Options, Call, Fault, FaultJournal}` and `stream::testing::dst`;
   - `journal_history::stamp::*`.

   `RootCertStore` must be the same `rustls` 0.23 that RTDB patches in from `vendor/rustls`.
3. **Storage names.** The storage names above have not landed. `multi/src/{agent.rs, reconcile.rs, application/residence.rs}` do not compile until they do.
4. **Storage crates.** The storage crates listed above do not compile until rtdb-3c finishes. This includes `server/src/multi.rs`, which `rtdb-multi` links through `rtdb-server`.
5. **Cargo.lock.** It must be regenerated: it lacks `rtdb-identity`, `aws-sdk-kms` and `aws-sdk-acmpca`, and still lists `rtdb-keystore-file` and the removed dependencies. `aws-sdk-acmpca` is not in the local cache, so the `aws` feature needs network access on its first build.
6. **Verus.** Areas in `verification/verus` name deleted tenure functions: `takeover_policy` (`choose`), `activation` (`fresh`, `drained`, `at_inspected_head`) and `writer_session` (`accepts_committed`). This change does not touch `verification/`.
7. **Unchecked code.** Peer frames nest an internally tagged `application::Request` inside the externally tagged `peer::Request`. `tokio` is assumed to have the `net`, `signal` and `macros` features through the workspace.

## Known functional gaps

- **Certificate renewal and the keepers.** `Keepers` keeps the TLS identity it was connected with. A renewed certificate reaches the keepers only when the node reconnects its handle.
- **Fork and restore basis.** `GenesisSpec` has no genesis image, so a child's genesis does not carry its parent's top-page digest (SPEC §5.7 step 4).
  The basis travels in the domain's `forks/<child>` marker and the child's `Forked` record instead, and the name intent records it.
- **Fork children are read-only.** A fork or restore child serves reads only until storage names its pages under its own incarnation.
  A restored name therefore refuses writes after the restore.
- **A restore past the root's hold.** A restore's basis is held for 15 minutes only. If no driver reaches `fork` within that time, the restore reverts to `Live(from)`, and the owner must ask again at a cut that is still retained.
- **Pool moves.** A move does not check that both pools share a storage domain. The lifecycle cannot map a pool to its domain.
- **Scripts and docs.** `rust/bench/*recovery*.py`, `rust/bench/local_planned_moves.py`, `rust/README.adoc` and `aws/terraform/rtdb-cluster/README.adoc` still name removed CLI commands. The superseded design docs are marked as such.
