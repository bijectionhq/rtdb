# Control-plane cutover

This note records the hard cutover of RTDB's control plane to the endgame design.
The governing design is Logkeeper [authority specification](https://github.com/bijectionhq/logkeeper/blob/1b70ea771670b4d2bbfd5f5058e2e665fe4edf01/docs/endgame/SPEC-r4-authority.md) (SPEC revision 4) and `endgame-ideal/IDEAL.md` draft 4, and the interface is Logkeeper [contract](https://github.com/bijectionhq/logkeeper/blob/0fa48e380e547b7df146ec6d90ad719480e34a79/docs/endgame/CONTRACT.md) revision 7.
The cutover first landed against `SPEC.md` revision 3 and `CONTRACT.md` revision 2, which revision 4 supersedes: the sections up to "Erasure deadlines of parked databases" record that work as history, and the "Draft 4" sections record the move to revision 4.
Nothing here was built or tested. Verification runs at the end, after the storage cutover (rtdb-3c) lands.

## What landed

Authority belongs to the log alone (R1).
A node holds a database because the keepers admitted its `Writer` claim.
It stops holding when it releases, is fenced, or the log ends.
The following mechanisms are deleted outright, and nothing keeps them alive for compatibility:

- the lease;
- directory records: `DeploymentRecord`, `MemberRecord` and its lease, `WriterAssignment` and `WriterHandoffPin`;
- the activation authority and shards, and the hosted writer's term constant;
- the root-stream binder;
- the control RPC (`ControlKey`) and the cell secret (`CellSecret`, route MACs);
- the gateway roster, the reaper, the controller and the receiver-clock lease;
- the file-backed key vaults: `FileKms` and `rtdb-keystore-file`.

| Spec part | Where it landed |
| --- | --- |
| P1 logs (claim, `release(to)`, `end(dispose)`, `extend`, `head_lin`, `stamp`) | `rtdb-logkeeper` (`Keepers`, `HeadLin`, the `log::Log` head register) and the writer-session crate (session, `plan` classification; since removed) |
| P3 location as a function | `multi/src/candidates.rs` (`rank`, standby, drain successor) |
| P4 table (`name#`, `route#`, `member#`, `worker#`, `due#`) | `rtdb-directory` (`Table`, `FileTable`, `DynamoTable`, `names`) |
| P5 key media | `rtdb-crypt::BucketKeyService` (versionless buckets, multi-Region KMS) |
| P6 identity | `rtdb-identity` (`NodeIdentity`, `Trust`, `Renewal`, issuance function, fake authority) |
| §5.1 activate | `multi/src/agent.rs` (`wake_verdict`, A5 to A9), `relay.rs`, `ingress.rs` |
| §5.5 to §5.6 move, drain, park | `Agent::{hand_off, drain, park}`, `agent/watch.rs` (watchdog, idle, certificate standing) |
| §5.7 to §5.13 name lifecycle | `rtdb-lineage` (pure `plan`) and `multi/src/application/lifecycle.rs` (driven on a pool node) |
| OD-SP10 RT reconciler | `multi/src/reconcile.rs` (`deadlines` and `drill` classes) |
| Peer requests | `cell/src/peer.rs`: mTLS with node certificates, role-checked per request |

### The integration pass

The integration pass made these changes:

- **Node ids.** The contract's `NodeId` is the certificate UUID as a `u128`, not a string. The adapter adds `node_id(rtdb_identity::NodeId)`, `parse_node(&str)` and `node_name(&NodeId)`. Member and route items write the hyphenated UUID, and the agent converts at every boundary.
- **Keepers TLS.** `Keepers::connect` builds Logkeeper's `transport::NodeIdentity` from the node's in-memory chain, key and trust anchors. The new `Trust::root_store()` supplies the anchors. Nothing reads certificate or key paths. A renewal reaches the keepers in place through `Keepers::renew` (see the Logkeeper adoption pass below).
- **Lifecycle over the peer channel.** `peer::Request::Lifecycle(application::Request)` and `peer::Answer::Lifecycle(application::Outcome)` were added. Only the `Reconcile` role may send them. The node's `NodeHandler` answers them through `install::answer`.
- **Node wiring.** `NodeSettings.domain` is the storage domain of the node's pool. `start_node` builds the `Lifecycle` over the agent, the table and the keepers. `rtdb-multi node` takes a new `--domain` flag, and the new `rtdb-multi lifecycle IDENTITY --node ADDR --request JSON` sends one lifecycle request.
- **Reconciler handler.** `LifecycleHandler::resume(&DueKey, &DueItem, &dyn Acts)` now has one signature for both the reconciler and the forwarder.
- **Writer databases.** `databases::{writer_databases, jobs}` are glue over one storage entry point, `DomainStorage` (listed below).
- **Simulation.** `rtdb-simulation` uses the new `Session`/`Router` API and no longer uses the directory.
- **Deletions:**
  - `rtdb-keystore-file`, the leftover `server/src/multi/activation/held.rs` and `multi/src/deployment.rs`;
  - the `rtdb multi-activation` and `rtdb multi-log init` commands;
  - the workspace `aws-sdk-dynamodbstreams` dependency;
  - the unused dependencies of `rtdb-multi`;
  - the `FileKms` token test in `rtdb-crypt`.

### The storage adoption pass

This pass adopts the storage names rtdb-3c landed on `main` (writer lane `8c45bf4fe4..cb96929919`):

- **Fork pins.** `Holding::fork` and `Held::fork` return the pin `(at, root)` that `MultiDatabase::fork` returns.
  `NameState::Creating` carries an optional [`Basis {parent, at, root}`](https://github.com/bijectionhq/rtdb/blob/a45caca9b4df2613809e298dd054104e0c2a8711/rust/crates/directory/src/names.rs#L35).
  A fork finds the root with `retained_root`, records the basis in the `Creating` intent, and only then calls `fork`.
  The drive pins the basis before the child's genesis and again before binding, so a deadline driver that finds the intent after a crash redoes `fork` with the same `at`.
  When the returned pin differs from the recorded basis, or the parent refuses `rtdb/basis-retired` or `rtdb/fork-conflict`, the create aborts, as an orphan create does.
  (This pass also had restore fork a successor; the in-place restore pass below replaced that.)
- **Abort before effect.** A fork aborts through the orphan abort, `Creating(db_id) → Dropped`.
  Every aborted child gets a `dispose`; the parent drops its pin with `ForkReleased{child}` once the child is disposed.
  One race is left for storage: a driver that read the intent before the abort can run `fork` after the child's disposal and write the marker again.
  That marker keeps the parent's root from collection for good. It is a leak, not a safety problem.
  Storage should refuse `fork` for a child that has a `disposed/<child>` tombstone, or `collect` should ignore such markers.
- **`retained_root` stays.** `fork` pins only a root published exactly at its `at`.
  Only `retained_root` makes that root at the head (it flushes) or finds the newest retained one at or below `cut`.
  It also refuses `rtdb/basis-retired` before any write, which `Restore{cut}` uses (through `Holding::cut_time`) to refuse a retired cut before any effect.
  Its hold lasts 15 minutes. An intent that records a basis therefore arms its lifecycle item within `BASIS_HOLD`, which is 12 minutes (15 minutes less a 3-minute margin).
- **Who writes `Forked`.** Storage does.
  The parent's `fork(child, at)` registers the pin in the parent's own root registry (no `forks/` marker).
  The child's first `DomainStorage::writer_database` appends `Forked{parent, at, root}` from that marker as the child log's first record, when the log is empty.
  The control plane orders the steps: intent, then `fork`, then genesis, then the first database after `Live`.
  Since the Logkeeper adoption pass below, it also puts the recorded basis in the child's genesis as its `ForkBasis`.
- **Fork children are writable.** They open through `writer_database` and `open_writer` like any database; the catalog re-incarnates the parent's pages under the child (`BoundedCatalog::reincarnate`, RTDB b9c4a5ed2f).
- **Collection.** Nodes collect, never workers: a worker's task role may create and read, never delete (SPEC R5, OD-SP14).
  A node collects one database at a time, `Reclamation::collect_db`, on the events that retire its files: a root cut's `collect` timer, an epoch trim, a fork edge closing, a pin released, a writer epoch ending and a disposal (`bounded-writer-cutover.md` §11.13).
  `Agent::run` drives only `Reclamation::audit()` every `domainStorage.collectionInterval` (`AgentOptions::collection_every`, 10 minutes by default), jittered between 0.5 and 1.5 times, on the first node of the node's own pool by `rank` for the domain (`multi/src/agent/collect.rs`); the audit counts pending records, tags and disposals, names strays as incidents, and deletes nothing.
  Concurrent collectors of one database are safe: each re-reads the lineage's registries and manifests before each delete, and a delete of a missing object succeeds.
  The node reaches its domain through `WriterDatabases::storage()`, which returns the `DomainStorage` that `domain_storage` built (`DomainStorage` is `Clone`).
  `MemberItem` carries a `role` (`node` or `worker`) that the member writes from its certificate.
  Each worker also writes its entry in its storage domain's roster, `worker#<domain>#<node>`.
  This is a P4 key class: a member item in the domain's partition (`Table::{query_workers, advertise_worker, withdraw_worker}`).
  Writers dispatch jobs over it (`RosterWorkers`); nothing collects from it.
  `candidates::members` returns node members only, so worker members are never activation, ingress, disposal or lifecycle candidates.
  The reconciler's former `rtdb.multi/no-collector` alarm is gone: the reconciler cannot map a domain to its pools, so it cannot tell that a domain has no node.
- **Park and jobs.** `Agent::park` calls `MultiServing::park() -> Result<Parked>`, which stops the holding's job loop and then parks between ordered writes.
  A failed park restarts the job loop, and the holding keeps serving.
  Every other end of a tenancy (planned release, drain, watchdog, certificate standing, `end`, `extend`, and a fenced holding) closes the view and then calls `MultiServing::shutdown_writer()` before the release, end or extend.
  A failed shutdown is logged; the release is still sent.
  After `open_writer` and `attach_multi` succeed in `Agent::install`, the agent calls `serving.run_jobs(dispatcher, pacing, demand)`, with `pacing.every` from `domainStorage.jobInterval` (`AgentOptions::job_every`, 30 seconds by default) and `pacing.backstop` twenty times it.
  The loop passes at once, then when the writer tick finds a new root and notifies `demand` (`Agent::plan_jobs`), never twice within `every`, and otherwise only at the backstop.
  A `run_jobs` error is logged and does not fail the install.
  The node builds one `rtdb_writer::JobDispatcher::new(storage.clone(), RosterWorkers::new(table), worker_client_tls(&identity)?)` in `Agent::new` and shares it (`Arc`) across all holdings.
  The worker's job service only serves jobs (`DomainStorage::serve_jobs`).
- **Configuration.** `node`, `worker` and the reconciler's drill build storage only through `rtdb_host::domain::domain_storage(configuration, scope, stamps, memory)`.
  That function reads the `domainStorage:` section (`{bucket, prefix, domain, collectionInterval, jobInterval, keyService}`).
  The ledger-cipher parameter it briefly took is gone: storage seals the key ledgers under a domain data key it derives from the domain's `KeyService` (`3b8e647e12`), so the control plane passes no cipher.
  The `--domain` flag stays until the configuration carries the domain everywhere; `reconcile --domains` stays, because one reconciler serves several domains.
- **Fork depth (SPEC §8 limit 18).** `NameItem.depth` is the number of fork edges from the name's database to a root database with no basis.
  It is fixed when `Creating` is written: 0 for a create, and the parent's `depth + 1` for a fork.
  Every later transition keeps it, and `names::admits` refuses a transition that changes it or a `Creating` whose depth disagrees with its basis.
  A fork therefore reads its parent's depth from the parent's `Live` item and never walks the lineage.
  A fork is refused with `rtdb.multi/fork-depth` (category incorrect) when the parent's depth has reached `D_fork`; the check runs before any intent is written.
  A restore is in place and creates no fork edge, so it is not checked and changes no depth.
  A declared-loss salvage forks nothing and is not checked; its successor keeps `from`'s depth.
  `D_fork` is `application::LifecycleOptions.fork_depth` (default `FORK_DEPTH = 8`), carried by `NodeSettings.lifecycle` and set by `rtdb-multi node --fork-depth N`.
  The lifecycle timings (`Timing`) now travel in the same options but keep their defaults; no flag sets them yet.
  A name item written before this field reads as depth 0, so a fork child that existed before the cutover counts as a root.
- **History window (O7).** A point-in-time restore or an as-of read may reach any committed position within the database's history window: 7 days by default, 1 day on a free tier, at most 35 days (`W_max`).
  - **Where it lives.** The window takes effect in the database's own log. `Record::HistoryWindow` folds into the head (`c86d75fd21`), so every wake and failover keeps it without reading the table.
    The control plane writes it only where it changes, and the lifecycle knows the name at each of those points.
    `NameItem.history_window_secs: Option<u64>` (serde default, omitted when `None`) records what the log holds.
  - **Default.** `rtdb-multi node --history-window SECONDS` (default `HISTORY_WINDOW` = 7 days, refused over 35 days at startup) sets `LifecycleOptions.history_window`.
    It is only the value a create, fork or window change uses when its request gives none. The resolved value is always written to the item, so only an item written before the field reads `None` (and takes the default).
  - **Create, fork and restore.** `Request::Create` and `Request::Fork` take an optional `history_window_secs`.
    A fork uses the request's window, else its parent's, else the default. A restore keeps the log's own window. A salvage keeps the item's window, so the successor keeps `from`'s: every transition but `Creating` and `Live → Live` keeps it (`names::admits`).
  - **Validated before any intent.** A window over `rtdb_fold::meta::MAX_HISTORY_WINDOW` (35 days) is refused with `rtdb.multi/history-window`, the code `MultiDatabase::set_history_window` uses.
  - **Applied before `Live`.** The drive runs `Finish::Bind` (`Creating → Live`, create and fork) and `Finish::Salvaged` (`Salvaging → Live(to)`) only once it has applied the item's window to the new database id.
    To apply it, the drive activates the database id and calls `Holding::set_history_window`, which appends only when `history_window()` differs.
    A redirect sends the request to the new database id's writer. `Gone` waits on the lifecycle item, and a failure fails the step, which is retried like the others.
    So a `Live` name always has its window in its log, and the install path does no per-name work.
  - **Changing it.** `Request::SetHistoryWindow{name, history_window_secs}` (role `Reconcile`; `None` means the node's default) applies only to a `Live` name.
    It CASes `Live(db_id) → Live(db_id)`, the one transition that changes the window, and then applies the window through the writer. A redirect or a failure leaves the CAS in place, and resending the request is idempotent.
  - **Reads.** `MultiDatabase::history_floor() -> Timestamp` (`9af7022bcc`) is the earliest system time an old-cut read can reach. `RestorePoints` reports it as the readable floor.
- **Restore points (SPEC §5.9, limit 12; EG-W4).** A fork or restore can land on any system time in the restorable range, as a fork of the current root capped at that time (storage `0ca17b9e60`…`8a15a2bc6e`). The readable floor and the restorable range are reported apart.
  - **Query.** `Request::RestorePoints{name}` (role `Reconcile`, read only) resolves like any name request and is answered by the writer through `Holding::restore_points`. Activating wakes a parked database, which is acceptable for a query.
  - **Answer.** `port::RestorePoints { readable_floor: {system_time_micros, history_window_secs}, restorable: {from_micros, through_micros} }`, from `history_floor()`, `history_window()` and `MultiDatabase::restorable_range()` (read only, no flush or hold).
  - **Restore refusal.** A `rtdb/basis-retired` refusal of `Restore{cut}` keeps its code, category and context, and its message names the restorable range and the readable floor.
- **Disposal completes through collection (SPEC §5.8 steps 4–7).** Storage no longer deletes a disposed database id's root registry: `Collector::dispose` tombstones its roots, and its files go only once the tombstones have lapsed (`c86d75fd21`, `9af7022bcc`).
  - **The `dispose` item drives it.** When the item fires, the deadlines class sends `Dispose{db_id}` to a node of the pool, and `Agent::dispose` runs there. No node needs to hold `db_id`. The agent first reads the item's version, then runs `Collector::dispose` (step 5, idempotent) and `Reclamation::collect_disposed(db_id)`, and acts on the answer:
    - `Remaining{until}`: it re-arms the item at `until`, which is about one collection grace ahead. `until` is a `rtdb_types::Timestamp` in microseconds, and the item's `due_at` is `Millis`, so the agent divides by 1000 and fires no sooner than one second from now.
    - `Gone`: step 7. Storage has already deleted `db_id`'s registry, prefixes, ledgers and unit keys, so the agent only deletes the `dispose` item. The name went `Dropped`, or `Live(successor)`, when the item was armed (`names::finish`).
    - `rtdb/not-disposed`, or any other failure: it re-arms the item 30 seconds ahead (`DISPOSE_RETRY`), so the item is not fired on every pass. Only the other failures are returned.
  - **Safe to repeat.** Every re-arm and delete is conditioned on the version read first, so a `dispose` item that a child's detach armed again (step 6) is never moved or cleared by a stale pass.
  - **Collection of database ids no node holds.** The domain-wide `collect` in `agent/collect.rs` now also sweeps every disposed database id whose tombstones have lapsed, so either path may finish first. A later `collect_disposed` then finds nothing left and answers `Gone`.
  - **`Destroy` items have their own request.** Until now the reconciler sent a `destroy` item as `Dispose{db_id}`, which would tombstone the roots of a database id that might still be live, and nothing ever cleared the item. Nothing in the tree arms a `destroy` item today.
    Storage owns key destruction:
    - a live database id's writer destroys its retired generations once the retired-generation grace has passed (`destroy_retired_generation`);
    - a disposed database id's unit keys go in the sweep that `collect_disposed` answers `Gone` for.

    So `Obligation::Destroy` now maps to `Act::Destroy` and `peer::Request::Destroy{db_id}` (role `Reconcile`). `Agent::destroy` only calls `collect_disposed`, never `dispose`:
    - `Gone` clears the item;
    - `Remaining{until}` re-arms it at `until`;
    - `rtdb/not-disposed` also clears it, because the writer's grace then owns the keys, and if the database id is disposed later its `dispose` item's `Gone` covers them.

### The Logkeeper fork-basis and renewal pass

This pass adopts Logkeeper main `7d93a78` (fork basis in the root genesis), `bb60e97` (in-place certificate renewal) and `7d907fd` (keepers write the archive root on `Create`). The lockfile pins Logkeeper `9875c7d`.

- **Fork basis in the child's genesis (SPEC §5.7).** `GenesisSpec.fork: Option<ForkBasis{parent, at, image}>` is part of the root bytes, so of the log id.
  The adapter's `LogSpec` gains `fork: Option<ForkBasis>`; `Keepers::genesis` passes it through and refuses a malformed basis (`parent == 0` or `at == 0`) with `InvalidInput` before any I/O.
  `HeadLin.fork` exposes `View.fork`: a reader of a child learns its basis from the log.
  A fork child's genesis carries `ForkBasis{parent: StreamId(parent db_id), at: basis.at, image: basis.root}`, built from the recorded `Basis` (`lifecycle::fork_basis`). A create carries `None`.
- **The database id id covers the basis.** `database id(&genesis)` is the stream id, so two children with the same nonce and different bases are different logs. Every genesis of a child is built from the basis its intent records:
  - A fork's request builds the basis first, then the genesis from a fresh nonce and that basis, and records both in `Creating`. Only that request holds the nonce, so only it creates the log; a deadline driver that finds the intent without it takes the orphan abort, as before.
- **The genesis is the child's only record of its basis.** The `forks/<child>` marker is deleted (storage seams lane). The first database builds `Forked{parent, at, root}` from `HeadLin.fork` alone, with parent = `Uuid::from_u128(fork.parent.0)`. The parent's pins live in its root registry and are released by `ForkReleased{child}` once the child has its own registered root or is disposed.
- **Renewal in place (SPEC P6).** [`Keepers::renew(&rtdb_identity::NodeIdentity) -> io::Result<()>`](https://github.com/bijectionhq/rtdb/commit/a954cfb86e53b30694bd9eb25e812a8c72873fc6#diff-2a8c8813d61ca983b961bcb21a8f04916db57fa735677b6d94f1229945457778) converts to Logkeeper's `transport::NodeIdentity` and calls Logkeeper's `Keepers::renew`. It refuses another key or other names, and keeps the current chain on any refusal. A handle built with `Keepers::over` has no certificate and returns `Ok`.
  `rtdb_identity::Renewal::on_renew(InstallHook)` registers a consumer of the chain; `InstallHook = Arc<dyn Fn(&NodeIdentity) -> Result<()> + Send + Sync>`.
  A renewal counts only once every hook has installed it, and the standing follows the validity the consumers present. If a hook fails, the renewal loop retries the hooks (not the CA) every `Policy.retry`, and the standing stays on the old chain.
  `rtdb-multi node` registers the keepers' hook right after `Keepers::connect`. Writers therefore never hand off because of a renewal. `Standing::Expiring` before expiry stays only as the fallback when renewal, or its install, has failed until `expiry_lead` before the presented chain expires.
- **Archive roots.** Since `7d907fd`, keepers write a log's archive root on `Create`. RTDB's create path calls `Keepers::create` and needs no archive bucket access for it.

### The in-place restore pass

Restore no longer forks a successor database id, ends the old one and moves the name.
That design broke erasure: an erase in the successor never reached the ended predecessor's files and keys before δ_e.
A restore now happens in place, on the same database id, log, keys and name (SPEC §5.9).

- **Requests.** `Request::RestoreAt{name, as_of, keep_undone}` and `Request::Restore{name, cut, keep_undone}` (`keep_undone` is serde default `false` and omitted when false).
  Both resolve the name item, which must be `Live(db_id)`, activate `db_id`'s writer, and call `Holding::restore_to(as_of_micros, keep_undone) -> Restored`.
  `Restore{cut}` first maps the cut to the system time of the newest retained root at or below it (`Holding::cut_time`: `retained_root(Some(cut))`, then `MultiDatabase::basis_time`).
  The answer is `Outcome::Restored{name, db_id, restored: {cap, at, root, kept}}`.
- **No intent, no transition.** The name item is only read as `Live(db_id)` and stays `Live(db_id)`; there is no CAS, no lifecycle item and nothing for `reconcile.rs` to resume.
  A concurrent drop or move is decided by the log: the writer's epoch is fenced or the log is ended, and the restore's append is refused.
- **Writer side (`Agent::restore_log`).** Under the holding's writer epoch and its turn lock, the writer:
  1. answers the head's last `Restored` when it is already at `as_of`, and changes nothing (idempotent repeat);
  2. seals its writer epoch: the view closes and the writer stops (`take`), so no write lands between the seal and `Restored`;
  3. calls storage's `MultiDatabase::restore_to`, which appends `Restored{cap, at, root}` on the same log;
  4. arms what the restored head owes, then releases to nobody, so the next activation installs the restored head.
  The storage calls sit in two functions behind one `TODO(storage round 32): confirm signature` in `agent.rs`, so adopting the landed API is a one-spot change. If `restore_to` fences the writer epoch itself, step 2 stays as the view close.
- **Masking.** A `Restored` record changes answers at older cuts, so it is appended with the masking bit (CONTRACT §5a). Storage sets it; the control plane only calls `restore_to`.
- **`keep_undone`.** Storage first forks the pre-restore head into a new database id and reports it as `kept`, which the answer carries so the caller can find it. Binding it to a name of the caller's choice (`keep_as`) is not done yet (see the gaps).
- **Salvage still moves the name.** A declared-loss salvage builds a new database id from the archive because the old log has lost its majority and cannot take an append. It keeps its own minimal state, `Salvaging{from, to, cut, lost}`, and its existing steps: wait for `to`'s log, `End{from}` (best effort), then `Finish::Salvaged` (`Salvaging → Live(to)`). `End{successor}` otherwise remains only for drop and pool moves.
- **Deleted.** `NameState::Restoring` and its `admits` rules, `NameItem::{restoring, restored, reverted}`, `rtdb_lineage::{restore_nonce, Step::Successor, Finish::{Restored, Reverted}}`, the `Successor` step, the revert path and the rule that a restore keeps the fork depth.
- **Name states** (`rtdb_store::directory::names`): `Creating{db_id, basis?}`, `Live{db_id}`, `Dropping{db_id}`, `Salvaging{from, to, cut, lost}`, `Moving{db_id, from_pool, to_pool}` and `Dropped`. A restore is not among them.

### Certificates name no role

A certificate names `{node, cell, pool}` and never a role; there is no cell-wide pool.

- **Task role names.** `rtdb.<cell>.<pool>.node` and `rtdb.<cell>.<pool>.worker` both map to `{cell, pool}`, and `rtdb.<cell>.control` maps to the reserved pool `control` (`rtdb_identity::CONTROL_POOL`), which Terraform refuses as a pool name.
  `Issuance::subject` refuses every other name, `rtdb.<cell>.ingress` included: the edge holds no certificate.
- **Certificates.** Every certificate carries the node, cell and pool URIs, and the constant `urn:logkeeper:role:node` only because Logkeeper's keepers refuse a certificate without a role URI (`src/stream/transport.rs`).
  `Subject::from_uris` refuses any other role URI.
- **Authorization.** `peer::admits` decides by pool: a takeover or handoff claim needs a peer of the receiver's own pool that the pool's member registers list as an unexpired node (`relay::NodeHandler`); operator requests and lifecycle acts need the `control` pool.
  The control process confines a lifecycle request from a node to that node's pool (`lifecycle_api::Caller`).
  Jobs and the zone peer cache admit only certificates of the process's own pool (`admit_pool`).

### The issuance function and the cell CA

P6's issuer is deployable code:

- **`rtdb-identity-issuer`** (`rust/crates/identity-issuer`, binary `bootstrap`) is an AWS Lambda custom runtime (`provided.al2023`, arm64).
  It is only the Lambda Runtime API loop, written over `reqwest` so it adds no Lambda crate; all issuance logic is `Issuance::handle` in `rtdb-identity`.
  The function URL uses `AWS_IAM` auth, so Lambda verifies the caller's SigV4 signature and passes its assumed-role ARN in `requestContext.authorizer.iam.userArn`.
  `Issuance` maps that ARN to `{cell, pool?, role}`, takes the node id from the ECS task id, checks the CSR, and signs through `PrivateCa` (`IssueCertificate` with the passthrough template, then `GetCertificate`) for `T_cert` = 24 h.
  The request and response are `issuance::{Request, Response}`, the bodies `FunctionUrlPort` (`--identity-url`) sends and reads. Refusals are function URL responses (403, 503), not invocation errors.
  It reads `RTDB_ISSUER_ACCOUNT`, `RTDB_ISSUER_CELL` and `RTDB_ISSUER_CA_ARN`.
- **Terraform** (`aws/terraform/rtdb-cluster/multi_identity.tf`), created when `var.multi.identity` is null:
  - `aws_acmpca_certificate_authority` in `SHORT_LIVED_CERTIFICATE` mode with an EC P-256 key (the issuer signs `SHA256WITHECDSA`). `var.multi.ca.type` is `ROOT` by default, for preview cells, and self-signed; `SUBORDINATE` is signed by `ca.parent_arn`, the regional root;
  - the Lambda and its function URL (`AWS_IAM`). Its resource policy grants `lambda:InvokeFunctionUrl` and `lambda:InvokeFunction` (via the function URL only) to the module's task roles and no one else;
  - the function's own role, allowed only `acm-pca:IssueCertificate` (with the passthrough template) and `acm-pca:GetCertificate` on that CA. It has no CloudWatch Logs grant, so the function does not log.
  - Every process's `--identity-url` and `--trust` default to the function URL and the CA's certificate and chain. A supplied `var.multi.identity` still overrides both.
  - The package is `var.multi.issuer.filename`, a zip with `bootstrap` at its root.

### The P4 table, and one cell per module instance

- **The table** ([former DynamoDB table](https://github.com/bijectionhq/rtdb/blob/40e319c00a268df72757dbf9d1f8d08e976f7e94/aws/terraform/rtdb-cluster/multi_table.tf)) is created unless `var.multi.table` names an existing one. Its schema is exactly what `DynamoTable` reads and writes:
  - key `pk` (S, hash) and `sk` (S, range). A `member#<pool>#<node>` item is stored at `pk = member#<pool>`, `sk = <node>`, and `worker#<domain>#<node>` at `pk = worker#<domain>`, `sk = <node>`; every other key is `pk` whole with `sk = "-"`;
  - the sparse global secondary index `due`: hash `due_shard` (S, `<domain>#<bucket>`), range `due_at` (N), projection `ALL`;
  - TTL on `ttl` (epoch seconds, on member and worker items);
  - `PAY_PER_REQUEST`, point-in-time recovery on, and deletion protection on unless `var.multi.table_deletion_protection` is false.
- **One module instance is one cell.** `var.multi.pool`, `var.multi.node` and `var.multi.worker` are replaced by `var.multi.pools = map(object({ node = {min, max, cpu, memory}, worker = {...} }))`.
  The node and worker services, task definitions, log groups, task roles and scaling targets are created per pool (`<pool>-node`, `<pool>-worker`), and ingress and reconcile once per cell, under the cell-scoped role names.
  Security groups and execution roles stay one per role kind, since every pool's nodes take the same peer traffic and read the same secrets.
  Every pool shares the cell's one storage domain (`storage.tf`, unchanged; O3's default of one domain per cell).
- **Leading keys, per pool.** A pool's nodes may write `name#*`, `route#<pool>#*`, `member#<pool>` and `due#<domain>#*`; its workers `member#<pool>` and `worker#<domain>`.
  Workers keep `member#<pool>` because `run_worker` still advertises a member item in its pool as well as its roster entry.
  `name#` keys carry no pool, so every node of the cell may write every name item; IAM cannot narrow them. Ingress and reconcile write nothing.
  The node's delete grant (`multi_node_disposal`) is attached to every pool's node role.

### The zone peer cache and placement identity

Storage's zone peer cache (`5adf445528`) asks a same-zone peer for a disk-cache miss before the provider. Its port, `rtdb_keys::storage::peer_cache::ZonePeers`, is implemented here, in `cell/src/zone_peers.rs`.

- **Roster.** `RosterPeers` reads two P4 sets: `member#<pool>#*` for this process's pool (its nodes and workers), and `worker#<domain>#*` for the storage domain's workers.
  It keeps the members in this process's zone that are `Serving` and advertise `peer_cache`. It reuses the list for 5 s, like `RosterWorkers`, and filters `expires_at` by its own clock on every call.
  `peers()` runs on the read path and never waits. A stale list starts one background refresh and is served in the meantime. A failed read keeps the previous list.
- **Member items.** `MemberItem` gains two optional fields, `cache` (the disk-cache lifetime, a UUID) and `peer_cache` (`IP:PORT`).
  `zone` was already there: `rtdb-multi` takes `--zone`, and the ECS launcher passes the task's `AvailabilityZone` from the task metadata endpoint.
  `MemberItem` is `deny_unknown_fields`, so a binary from before this change refuses member items that carry the new fields. Every reader of a cell's table must run this revision before any writer does.
- **`NodeId`.** The peer cache's `NodeId(u128)` is `Uuid::as_u128` of the member's `cache` (falling back to its node id), via `zone_peers::peer_node`.
  `as_u128` is big-endian. So `NodeId`'s order, its `{:032x}` form that `PeerFetch` ranks by, and the hyphenated UUID text that `rtdb_types::affinity::rank` breaks ties on all sort the same way.
- **Wiring.** Nodes and workers with a disk cache call `attach_peer_cache` and spawn `serve_peer_cache` on `--peer-cache-port`. The port defaults to `zone_peers::PEER_CACHE_PORT = 3003`, after peer 3001 and jobs 3002. It binds on the IP of `--peer` (node) or `--listen` (worker), and `0` picks a free port.
  Both directions use the job protocol's mTLS: `identity.client_config` and `server_config`, each with `admit_pool(scope)`.
  `peerCache.enabled: false` leaves a process out entirely: it neither asks peers nor serves them, and it advertises no `peer_cache`.
  The worker now takes `--cache PATH` (1 GiB when the configuration names no `diskCache`). It opens the cache itself and closes it after its listeners stop.
- **Terraform.** `multi_network.tf` adds `aws_vpc_security_group_ingress_rule.multi_peer_cache` on port 3003, one rule for each (listener, source) pair of `node` and `worker`, so traffic is allowed in both directions and from no other group. `multi.tf` maps the port on both task definitions, passes `--peer-cache-port`, and gives workers `--cache`. `terraform fmt` and `validate` pass on a scratch copy (validated through a wrapper root module, because the module declares `aws.replica`).
- **Domain reads go through the disk cache.** `domain_storage` and `observed_domain_storage` take `cache: Option<&Arc<DiskCache>>` and pass it as `DomainOptions::read_cache`.
  The node passes `server.disk_cache()`, and the worker passes the cache its `--cache` opens before it builds its job service. The reconcile drill's scratch databases pass `None`.
  The domain's units (data files, artefacts, catalog pages and roots, erasure notices) are read from that cache, then from the zone peer it consults, then from S3. Every other key family is read from S3 alone (`KeyFamily`, `rtdb_keys::storage::read_tiers`).

### Placement gaps

1. **The writer outside the reader set.** After a move, drain or overload, the writer can sit outside `rank(db_id)[..read_fanout]`.
   **Choice:** the writer stays in the reader set; nothing rebinds it toward `rank[0]`. `candidates::readers(db_id, route, members, now, read_fanout)` returns the writer first, when the route names a member that passes the hard filters, then `rank` without it, `read_fanout` members in all.
   Reasons:
   - The writer is the one reader that never catches up.
   - A rebind costs a writer epoch handoff. It would also fight the drain or overload that moved the writer: `rank[0]` may be the node that shed it.
   - A quiet database already returns to `rank[0]` without a new mechanism. It parks after `park_after`, and its next activation walks `rank`.

   The writer takes the last rank slot, so the set never exceeds `read_fanout`, and the keepers' bound on reader sessions, tail reads and `Observe` rounds is unchanged. `rank[0]`, the failover candidate, stays in the set whenever `read_fanout` ≥ 2.
   Ingress does not route reads to readers yet (stateless readers, boundary 4 L14). The function is the one place that routing will call.
2. **Rolling deploys reset cache warmth.** A process's node id is its ECS task id. The issuance function sets it from the caller's session name, the certificate's CN and URI SAN carry it, and the caller can never choose it.
   So the id cannot outlive the task, and the certificate subject cannot follow a persisted id without giving up that property.
   The cache instead gets its own identity:
   - `zone_peers::cache_lifetime` keeps a UUID in `<cache>/.rtdb-cache-id`, written only once `DiskCache::open` holds the cache's exclusive lock, and reuses it when present.
   - Members advertise it as `cache`. `candidates::rank_key` orders members by `MemberItem::rank_id`, which is `cache`, else the node id.
   - What `rank` returns still names each member by its certificate's node id, so `successor`, `release(to)`, route hints and every authority check are unchanged.

   A restart that keeps its NVMe cache therefore keeps its place in writer placement, collection, and the peer cache.
   On the current Fargate services, task storage does not survive a task replacement, so every lifetime is new there. The persisted id pays off on hosts that keep the cache directory.
   Not done: `RosterWorkers` (job dispatch, `cell/src/databases.rs`) still ranks workers by node id. It should rank by `rank_id` too, but that file was being edited in parallel.
3. **`read_fanout` and demand-driven `k_d`.** SPEC P1 puts `read_fanout` in genesis `config`, changed by a writer-committed `Config` record. Boundary 4 §2.7 wants `k_d` to grow with measured read demand.
   **Proposed owner: the writer.** It is the only process that may commit `Config`, and it is always in the reader set (gap 1).
   Ingress spreads reads over the `k` readers least-loaded first, so the writer sees about `1/k` of the demand. Its own read rate times the current `read_fanout` estimates the total without any reader reporting to it.
   The writer raises `read_fanout` when that estimate stays above a per-reader target, lowers it after a sustained quiet period (with hysteresis), and caps it by configuration.
   Not implemented, because it is not small:
   - The adapter has no `Config` record append, and no fold of it.
   - Genesis writes `StreamConfig::default()` (`application/lifecycle.rs`).
   - Nothing reads `read_fanout` yet: ingress learns no config from the preamble, and reads are not routed to readers.

### Erasure deadlines of parked databases

A database that commits an `Erase` and then scales to zero must still meet its legal erasure deadline δ_e.
A parked database runs nothing, so the control plane wakes it. This pass wires the storage ports landed in `54acf2aa68`, `30d026b686`, `500fa4c301` and `ca461f956e`.

- **Owed items.** [`Obligation::Owed{pool, reason, through, exact}`](https://github.com/bijectionhq/rtdb/blob/a45caca9b4df2613809e298dd054104e0c2a8711/rust/crates/directory/src/lib.rs#L432) is a P4 due item, `due#<domain>#<bucket>#<db_id>#<reason>`.
  - `through` is the log position of the head the obligations were folded at (`rtdb_store::directory::obligations::ObligationSet`, storage `44850ed37c`), serde default 0. Positions grow across epochs.
  - `exact` (serde default `false`) marks an idle arm at the obligation's exact time (park, writer epoch end, pool move); a serving writer's arms and clears (`tend`, commit-time) are not exact.
  - Every write of an owed item is conditioned on its rank `owed_rank(through, exact) = through * 2 + exact`, which orders `(through, exact)` lexicographically in one number. `Table::arm_owed` writes only when the key holds nothing or an item of rank `≤` the new one, and `Table::clear_owed(key, through, exact)` deletes only an item of rank `≤` its own. Equal ranks overwrite. Both use `Condition::OwedRank`: one comparison on the `owed_rank` attribute on DynamoDB (an item without it reads as 0), and the check under the file table's lock elsewhere. A failed condition is success: a newer fold, or an exact arm of the same fold, owns the item.
  - `OwedReason` mirrors `rtdb_store::directory::obligations::ObligationReason`: `FinishRotation`, `WakeLaggards`, `RetirementDeadline` and `ErasureDeadline`.
  - Each reason has its own `DueKind` (`finish_rotation`, `wake_laggards`, `retirement_deadline`, `erasure_deadline`), so a database id holds at most one item per reason. Storage reports at most one obligation per reason.
  - The deadlines class maps all four to `Act::Activate` in `pool`, as it does detach, erase pull, flush and erase.
  - The writer owns the items, and the reconciler only fires them. A wake that fails leaves the item due, so it fires again.
  - The items are timeliness only (EA15). An item that fires early or twice wakes a database that owes nothing, and that writer clears it.
  - The code is in `multi/src/agent/owed.rs`.
- **Every route to idle arms them first.**
  - *Orderly park* (`Agent::park`): after `MultiServing::park()` returns `Parked`, the agent arms one item per `Parked.obligations` at its exact time, then routes `Parked` and releases.
    If an arm fails, the park is refused: the job loop restarts, nothing is released, and the holding keeps serving.
  - *Planned release, drain, serving watchdog and certificate standing* (`Agent::end_tenancy`):
    1. The view closes and `shutdown_writer` stops appends.
    2. The agent folds the obligations from the closed database (`MultiDatabase::obligations`). If that fails, it uses `DomainStorage::obligations(db_id, log)`.
    3. It arms them at their exact times, then releases.

    If an arm fails, no release is sent. The writer epoch then fails over after `q_W`, and the items the writer armed while it served stand.
  - *Pool move* (`Agent::extend_log`): the same, with `Activate` aimed at the new pool once `extend` succeeds, and at this pool otherwise.
  - *End* (`Agent::end_log`): arms nothing. An ended log is disposed of, and its keys go with its files.
  - *Fenced holding*: arms nothing. The new writer epoch's writer owns the items.
  - *Crash*: there is no RTDB route. The writer's process is gone, and Logkeeper's steward takes custody without telling RTDB. The RT reconciler observes only due items and drill names, never an idle database id, so it never sees one to arm for.
    So a writer keeps its items armed while it serves:
    - `Agent::run_owed` runs every `TEND_EVERY` (60 seconds) and calls `Agent::tend` for each holding.
    - An obligation due within `COVER` (5 minutes) is armed `COVER` ahead. The serving writer does that work itself, so the item only covers its crash.
    - A crash leaves the items armed. They fire `Activate`, the activation fails the writer epoch over, and the new writer settles them.
    - A crash delays an obligation by at most `COVER` plus `q_W`. δ_e is measured in days.
  - *Commit-time arm* (`agent::OwedSink`, storage's `ObligationSink` from `e74949f6cb`): a writer's `DomainStorage` carries the sink (`with_obligation_sink`, next to `with_waker` in `databases::writer_databases`). Scratch databases and worker jobs get none.
    - Storage calls it with the database's full obligations once a commit that changes them is durable and before its reply: an erase, a rotation's start, a `KeyRetirement`, the end of `reclaim_keys`, and a custody revocation.
    - `Agent::arm_at_commit` arms them as `tend` does (`awake`, the holding's pool). A database this agent does not hold is left alone: the writer epoch's writer owns its items.
    - The databases are built before the agent, so `start_node` binds the sink to the agent once it exists. Until then every arm fails.
    - It cannot serialize with `tend` under the holding's turn: it runs inside the commit, and the turn's writers wait on commits (`park`, `owes_notices`, `tend`'s reclaim pass). It needs no serialization: every arm (commit-time, `tend`, park, writer epoch end, pool move) writes each reason from its full set under the set's `through`, so whatever order racing writes land in, the table holds the newest fold. There is no cache of what was armed, no ticket and no retry.
    - Exact beats cover at an equal position. Two sets at one `through` differ only in `WakeLaggards` times and in exact versus covering times. A `tend` re-arming a cover at the same position moves the cover on, as intended (equal rank). A commit-time cover or awake clear landing after a park's exact times at the same position cannot displace them (lower rank), so a parked database's deadline never fires late. Exact times are never later than covers, so the ordering can only make an item fire sooner: a park whose arm failed partway keeps serving with some exact items, which may fire at the writer (an `Accept`) until its next commit raises `through`.
    - A clear deletes the item, so a stale arm landing after a newer clear can re-create it. That item is only spurious: it wakes a database that owes nothing for it, and the writer clears it (EA15). A stale write never moves or removes a newer fold's item, so no obligation is lost.
    - If the arm fails, the reply still goes out, storage logs `rtdb_obligation_arm_failed`, and the next `tend` (or `reclaim_keys`) arms the items.
  - *Install failure after a claim* (`wake_verdict`): the release is immediate, and nothing new is armed, because nothing was served. The item that fired the wake is still due, so it fires again.
- **On wake.** `open_writer` finishes a pending erasure (`finish_pending_erasure`) but runs no reclaim pass. `park` doesn't run one either, and a flush runs only `reclaim_generations`, and only after a cut.
  So applying ancestors' notices, waking laggards, and destroying a generation at its deadline need `reclaim_keys`.
  After each install, `Agent::install` spawns `tend(db_id, reclaim = true)`. It runs `reclaim_keys` off the activation's path, then re-arms the items as a serving writer does.
  The periodic tend runs `reclaim_keys` again whenever an obligation is due.
- **No park while notices are owed.** After `serving.park()`, and before arming or releasing, `Agent::park` checks `DomainStorage::owes_notices(db_id)`.
  While it is true, or when the check fails, the agent runs `reclaim_keys` to apply the notices, restarts the job loop, and keeps serving.
  The check reads the newest *registered* root, so it runs after the park's flush has registered the root that applies the notices. Checking before the flush would never let a freshly woken descendant park.
- **Waker** (`multi/src/waker.rs`). `PoolWaker` implements [`DescendantWaker`](https://github.com/bijectionhq/rtdb/blob/54acf2aa6811c789eb7fe9fe151c67d00d511803/rust/crates/db/src/multi/notices.rs#L62) as `Activate` without a splice: `Ingress::wake` over the node's own `Dialer`, since the `Node` role may send `Activate`.
  It resolves the descendant's pool from its log's placement, `head_lin().writer_scope.pool`, the same source `wake_verdict` uses for `Gone{rescope}`. If the node may not read that log, it falls back to its own pool.
  `wake` is synchronous, so it spawns the request and logs a failure. The parent's reclaim pass asks again once per collection grace, and the parent's `WakeLaggards` item keeps it waking.
  `databases::writer_databases` passes the waker through `DomainStorage::with_waker`, which copies it into every database's `MultiOptions.waker`. No `MultiOptions` literal lives in `multi/`.
- **Erasure observer.** `process::start_node` now builds the writers' databases after `ServerDriver::open_placed_application`, with [`observed_domain_storage`](https://github.com/bijectionhq/rtdb/blob/ca461f956e66a3dfe334a9e2c358316b0474a0ec/rust/crates/server/src/multi.rs#L33) and `server.node().erasure_observer()`.
  So forced erasures reach the counter that `Node::metrics_provider` publishes.
  `NodeSettings.databases` is gone. `start_node` opens the domain from the configuration as given, cloned before the node's own adjustments, and shuts the server down if that fails.
  Scratch databases (the drill) and worker jobs keep `domain_storage`, with no observer and no waker.

### Draft 4, phase 3: the control plane on the head register

Authority is the head register's alone (IDEAL draft 4, SPEC r4 §3). Every lifecycle event is one seal through
`rtdb_log::keeper::log::Log`, plus create-only and CAS writes on the registers around it. The control plane
writes no seal of its own.

**Registers** (`directory/src/registers.rs`, `store.rs`, `s3.rs`). `route/<cell>/<name>`, `name/<pool>/<name>`
(`Bound{db} | Dropped{db} | Moved{pool}`, no intent states, no fork depth), `member/<pool>/<ring>/<node>` and
`due/<pool>/<hh>/<at>/<kind>/<id>`, on a `ConditionalStore`: `FileStore` for development, `S3Store` (feature `s3`)
in production. Every put sends `If-None-Match: *` or `If-Match`. `SlowDown`/503 answers `Overloaded`, so callers
queue rather than fail. `rtdb-multi node --registers file:PATH | s3://BUCKET/PREFIX`.

**The cell module** (`cell/src/`).
- `lifecycle.rs`: create, wake and failover, park, planned move, drop, pool move, fork, restore and declared loss,
  each as its SPEC r4 §3.3 table, with the timer that covers a decision created before the decision's CAS. The
  `awake` timer is created before every wake's CAS.
- `timers.rs`: create-only `due/` markers. They never seal; a fired marker sends its act into the pool. A segment
  timer (`orphan`, `fence`) carries its subject in the marker's body from its create-only put
  (`DueRegisters::arm_segment`, `SegmentSubject{db, members}`): an r4 fence addresses a segment by its genesis, which the
  runner asks the members for (`Log::genesis(id, members)`, checked against the id).
- `edge.rs`: the edge caches route and ranked ring, and a stale ring costs a redirect. `Control` is the only writer
  of `route/`.
- `rank.rs`: bounded `rank` over the first `k = 8` nodes clockwise. The ring holds nodes only: workers share
  `member/<pool>/`, so the walk reads records and lists further until it has `k` nodes or has seen the whole ring.
- `fresh.rs`: fresh reads at any node through `Log::query`, and a read-your-writes token.
- `seam.rs`: the storage seam.

**The deadline property.** An obligation reaches a `due/` marker by three routes:
1. at commit, before the acknowledgement (`TimerSink`, storage's `ObligationSink`);
2. on every open and before every park (`arm_owed` over storage's `due()`/`park_cold().due`): this is the crash cover;
3. by the `awake` timer, which fails a dead writer over, so that route 2 runs.

Markers are create-only, so no arm displaces another. This is why the fold-position rank of P4 owed items is gone.

**Segment timers.**
- `orphan/<S>` is armed before every seal over a `Hot` head (failover, takeover, a self-seal through a wake), for the
  segment `S` that seal fences, with `S`'s members. Logkeeper's seal prepares the new segment inside the call, so the
  control plane cannot name `S′` before its CAS (SPEC r4 §3.3 names `orphan/<S′>`); the timer covers the segment the
  CAS fences instead.
- On fire it fences `S` through the log, then re-reads the head. If the head still names `S`, the keepers found its
  writer silent (the fence passed) and it can append nothing more: the runner asks a pool node to fail the database
  over (`wake(db, failover)`), which opens through `Won::failover`. A fence refused `NotSilent` means the writer is
  alive, so the timer settles. A runner never fences a segment it writes itself. It does not `drop(S)`: a sealed `S`
  is the tail of the failover above it, and storage's epoch trim drops tail segments it passes.
- `fence/<S>` (declared loss) carries the same subject and retries until the fence lands.

**The agent** (`multi/src/agent.rs`).
- Wake, failover and redirect go through `CellLifecycle`.
- A writer opens with storage's `open_writer(Won)`.
- Park is `park_cold`, then the due timers it returns, then `seal_parked`. `rtdb/park-unsettled` fails over to a new
  segment of the same node.
- A planned move (`release --to`, a drain) is two halves, because a seal installs only the sealer's own key: the old
  writer calls `MultiDatabase::fence_for_move()` (stop, drain, fence its own segment, withdraw) through
  `CellLifecycle::move_writer` and `Writer::fence_for_move`, then sends the target the `Takeover` peer request, and
  the target seals `Hot{old} → Hot{itself}` (`wake` with `failover`). Keepers let anyone fence a segment its writer
  already fenced, so the target need not wait out `q`. If the target never takes over, the `awake` timer fails the
  database over to a ranked node.
- A failover opens through `Won::failover`, which walks the genesis predecessors to the newest root object.
- Self-seal (SPEC r4 §3.3, keeper loss): when `MultiDatabase::needs_reseal()` is true (a member fenced the writer's
  segment, so an append saw `Fenced`, or a member was lost), `CellLifecycle::reseal` arms the `awake` timer, withdraws
  the database, calls `Won::reseal(log, store, db)` (`Storage::reseal_writer`) and opens a fresh database with
  `open_writer`; the node keeps serving at the new head version. It is checked when the writer tick visits the
  database, within `AgentOptions::reseal_every` (1 s) of an append or a use, most unflushed bytes first among the
  databases due (`multi/src/agent/deadlines.rs`), and when a splice or call on the database ends with the writer
  needing it (an append error).
- A declared-loss successor serves only once `lost/<parent>` names it: `may_serve` reads the parent from the `Cold`
  head's `ForkRoot` before the wake's CAS, and the opened fold's `MultiDatabase::lost_parent()` again after
  `open_writer`; both refuse `rtdb.multi/loss-undeclared` unless `DomainStorage::lost_successor(parent) == Some(db)`.
- A fork child's birth root is put (`rtdb_fold::placed_roots::put_birth_root`) before its `Log::create`, on the hot path, the cold
  path and a restore's kept fork; `loss_successor_root` gets it from `fork_lost`.
- A drain moves databases to their `rank` successors, most unflushed bytes first (§9 Q7,
  `MultiDatabase::unflushed_bytes`).
- The member record goes to `member/` with the node's writer key digest, which maps a `Hot` head's writer to an
  address.

**The control process** (`multi/src/control.rs`, `rtdb-multi control`, role `control`). It serves the admin API over
the peer protocol (`rtdb-multi admin --control ADDR --request JSON`): `create`, `drop`, `fork`, `restore` with
`keep_undone`, `move` (pool move), `declare_loss`, `route`, `set_history_window`, `set_tier` and `restore_points`. It writes only `route/` (`cell::edge::Control`); every
other step is a `cell::wire::Act` sent to a ranked node of the database's pool, which runs it on its own
`CellLifecycle` under the pool's IAM grants and answers `Redirect` to the writer or `Elsewhere`. A declared loss is
operator-only and carries termination evidence: at least two distinct segment keepers by id, the terminated
instances, a statement and `confirmed`.

**Readers moved onto the registers.**
- Ingress resolves through `cell::edge::Edge` (`route/` → `name/` → ranked ring) and moves a redirect target to the
  front of the cached ring.
- Workers advertise `member/<pool>/` records with `role: worker`; writers dispatch jobs over them
  (`databases::MemberWorkers`). They take no slot of `rank`'s ring, so a pool with workers still yields `k` node
  candidates (`rank::tests::workers_take_no_ring_slot`).
- `PoolFormatGate` reads `reads_up_to` from `member/<pool>/` through `records_format_gate`.
- The waker arms a `due/` `erasure` timer in the node's pool.
- Zone peers and the domain's collector read `member/<pool>/`.

**History window and restore points (O7), restored.** The phase deleted them with the intent-state lifecycle; they
are back as acts.
- `set_history_window{name, window_secs}` and `restore_points{name}` are admin requests. The control process routes
  each as an act (`Act::SetHistoryWindow`, `Act::RestorePoints`) to a ranked node of the database's pool, which follows
  a `Redirect` to the writer.
- The node runs it on the writer (`CellLifecycle::{set_history_window, restore_points}`), waking a parked database
  first: the window is a logged record, and the range needs the folded head. Waking to read restore points is
  accepted.
- Set goes through `MultiDatabase::set_history_window`, and appends nothing when `history_window()` already equals the
  window. Widening applies only going forward: history the old window let go stays gone.
- Restore points answer `{readable_floor: {system_time_micros, history_window_secs}, restorable: {from_micros,
  through_micros}}`, from `history_floor()`, `history_window()` and `restorable_range()`.
- Bounds: more than 0 (storage reads 0 as the default) and at most the name's tier's cap (`check_window`, code
  `rtdb.multi/history-window`; the 35-day ceiling is storage's own check), checked at the control process and again
  on the node.

**The tier (O7), on the route.** Owner decision: a name's tier lives on its route record, which only the control
process writes.
- `route/<cell>/<name>` holds `RouteRecord{pool, tier}` (`rtdb_store::directory::registers::route::Tier`, `free` or `standard`), register
  format 1. Every route is written with its `tier`, `standard` included: this is a hard cutover, so no reader that
  predates the field is kept. A route with no `tier` still decodes as `standard`, for robustness only.
- Caps and defaults: `Tier::max_history_window()` is 1 day for `free` and 35 days (`rtdb_fold::meta::MAX_HISTORY_WINDOW`) for
  `standard`; `Tier::default_history_window()` is 1 day and 7 days (`rtdb_fold::meta::DEFAULT_HISTORY_WINDOW`).
- A database is born with its history window: the window rides in its birth root (`Storage::empty_root(db, window)`
  for a create, `ForkRoot{.., window}` for a fork), so it holds from the first record. There is no second step: a
  create or fork either exists with its window or does not exist. Storage refuses a window of 0 or past 35 days
  (`rtdb.multi/history-window`) before anything is written.
- `create{name, pool, tier?, window_secs?}`: `tier` defaults to `standard`. The route is written with the tier; the
  node reads it back and creates with `window_secs`, else the tier's default, checked against the tier's cap before
  anything is written (`CellLifecycle::create_windowed`, `create_window`). A `free` database is born at 1 day.
- `fork{parent, child, as_of_micros?, tier?, window_secs?}`: `tier` defaults to the parent's. The child is born with
  `ChildWindow{asked: window_secs, cap: child's tier's cap}`: the asked window (checked against the cap first), else
  the parent's window at the fork point, at most the cap (`CellLifecycle::fork_windowed`). A `keep_undone` fork's
  route takes the restored name's tier, and the kept child is born with the restored name's window, capped by that
  tier.
- A window past the tier's cap is refused `rtdb.multi/history-window` by the control process before any route is
  written, and again by the node, which reads the route's tier from the register (`CellLifecycle::tier`; a name with
  no route reads as `standard`) before it creates, forks or sets a window.
- `set_tier{name, tier}`: the route is rewritten by CAS (`Control::set_tier`). When the new cap is below 35 days (a
  downgrade to `free`), the control process then reads the window (`RestorePoints`) and, if it is wider than the cap,
  sets it to the cap (`SetHistoryWindow`), in the same request and after the route. The narrowed window applies going
  forward, as every window change does. An upgrade changes only the route; the window widens only when
  `set_history_window` asks. A retry re-checks the window, so a downgrade whose narrowing failed is finished by
  sending it again.
- A route repair (`route`) and a pool move keep the tier the route has.

**Deleted in this phase.**
- The agent's claim and release, its tenancy epochs, the serving watchdog (`w_serve`, `--w-serve`), writer epoch
  confirmation and the agent's `ReadFence`. The node now runs with `read_fence: None`.
- Route hints, forged-route repair and route quarantine.
- The old obligation machinery: `agent/owed.rs` (`OwedSink`, owed items, `owed_rank`, `tend`).
- `--fork-depth` and every control-plane copy of the fork depth. Storage's root encoding and `fork_cold`
  (`rtdb/fork-depth`) own it.
- `Role::Reconcile`, replaced by `Role::Control`; then `Role::Steward`.
- The intent-state lifecycle: `multi/src/application.rs`, `application/{lifecycle,port}.rs`, `install.rs`,
  `directory/src/names.rs` and `rtdb_lineage`'s name states, plans and nonces (`rtdb_types::lineage` keeps `LineageDbId`, `Digest`
  and `validate_deployment_name`).
- The reconciler (`reconcile.rs`, `rtdb-multi reconcile`, `Forward`) and the `Lifecycle`, `Dispose` and `Destroy`
  peer requests.
- The old ingress walk and `candidates.rs`; `RosterWorkers`; the table-backed format gate, waker and zone peers.
- The P4 `Table` trait, `FileTable` (`directory/src/file.rs`), the DynamoDB backend (`dynamo.rs`, feature `dynamodb`,
  in `rtdb-directory` and `rtdb-multi`), `--table`, `--domain`, `--history-window` and the P4 member item writes.
- In `logkeeper`: the `FencedLog`/`TerminalLog` port (`port.rs`), `LogHandle::claim_serving`,
  `HeadLin::{view, classify}` and the `Classification`/`HeadView` re-exports; the system trace's steward client and
  its custody scenario.
- In the test-cell pass: `LogHandle` with its claim and release, `Keepers::{create, log}`, and storage's claim-based
  hooks (`DomainStorage::{claimed_writer_database, scratch_on, obligations}`, `MultiDatabase::open_from_root`,
  `begin_fork`, `Stream`'s keepers log).
  Every test cell runs on `MemoryLog` through `rtdb_writer::test_support::LogCell` (feature `test-util`), and the node's `multi_serving/read_fence.rs` moved into `multi_serving.rs`.
- In this phase's writer-seam pass: `NodeSettings.keepers` and the node's keepers log connection and renewal hook
  (`Keepers::connect` in `rtdb-multi node`). A writer appends through the head register's `Log`; `--log` and the
  cell limit flags are still accepted, unread, until the r4 `Log` adapter takes them. `KeeperWitnesses`/`NoWitnesses` left
  `multi` with storage's `d290ce43b8` (a storage domain decides timed writes on its own clock); the `WitnessSource`
  trait stays for flight-sql.

**Closed by Logkeeper phase 2** (Logkeeper `b14c9c1d` deleted the rev-3 kernel, claims, writer epochs, steward, custody,
stamps, archive and log contract): `Keepers`, `Keepers::stamp`, `HeadLin`, `confirm_serving`, `CellLimits`,
`LogSpec`, the history proofs (`proof.rs`), the stream and genesis text forms, the system trace with its fixture and
scenarios, the W9 `gate.sh` and the legacy `60294046` pin.
RTDB's log readers and writers keep their own `DbLogError`/`Page` vocabulary (`rtdb_log::keeper::log`),
and the Flight DST effect queue is RTDB's (`rtdb_simulation::scheduler`).

**Closed by storage's writer-seam rounds 3 and 4** (`f4e7999506`, `edc5bb4db9`, `b74e972cc4`, `d154db8655`,
`d290ce43b8`, `c7bf0db7d6`): the mirror carries `Next::End{lost, evidence}` and the control plane passes the
operator's `LossEvidence`; the memory mirror lets anyone fence a fenced segment, so a takeover passes; segment timers
fence again (their markers carry the members); `DomainStorage::{writer_database(db_id, signer), newest_root, lost_successor}`,
`MultiDatabase::{lost_parent, unflushed_bytes, needs_reseal, fence_for_move}` and `Won::{reseal, failover}` are
wired; `domain_storage` takes no `WitnessSource`.

**Closed: TODO(r4-api).**
- The free tier's 1-day history window cap: the tier is on the route (see "The tier (O7), on the route"), and
  `check_window` enforces its cap at the control process and on the node.
- `create` and `fork` take a history window (`window_secs`) and a tier. A `free` create is born at 1 day; a fork
  without a window is born with its parent's, capped by its tier.

### Draft 4: the adapter's lifecycle actions

The client-facing adapter proto (`rtdb.adapter.v1`, `396a8616d8`) defines `create`, `drop`, `fork` and `restore` for
the control plane, naming databases by their 16-byte id. They are served by the control process
(`multi/src/lifecycle_api.rs`), not a node: only the control role may write `route/`, `named/` and `retry/`, and the
control process already routes every act to a ranked node of the database's pool and follows `Redirect` to the writer.
Clients never dial it. The node whose Flight server authenticated the client serves the exchange with
`rtdb_adapter_server::protocol::lifecycle_exchange(relay.bind(principal), first, requests)` over a `LifecycleRelay`, which forwards
each decoded request as `peer::Request::Lifecycle{principal, verb, request}` under the node's certificate (the node
vouches for the principal, as ingress does for pgwire); the control process answers `Answer::Lifecycle` with the
verb's reply. `peer::admits` takes it from `node` and `control` certificates.

| Action | Before the act | Act | Answer |
| --- | --- | --- | --- |
| `create{name, window_micros?}` | route `name → --lifecycle-pool, --lifecycle-tier` | `Create{window_secs, db}` | `Created{db}`, after `named/<db>` |
| `drop{database_id}` | resolve the id | `Drop` | `Dropped` |
| `fork{database_id, child_name, at}` | resolve the parent; route the child at the parent's tier | `Fork{at_position, db}` | `Forked{child, Cut{parent, at, time}}`, after `named/<child>` |
| `restore{database_id, to_micros, keep_undone?}` | resolve the id; route the kept name at the tier | `Restore{keep_as, kept}` | `RestoreDone{ChangesRestored?, kept}`, after `named/<kept>` |

- **Tier and window at birth.** A create is born at `--lifecycle-tier` (default `standard`) with the request's
  window (whole seconds), else the tier's default; a fork and a kept fork take the parent's tier and window, capped by
  it. There is no second window step. Without `--lifecycle-pool` a create is refused `Unsupported{create.pool}`.
- **The fork's cut time.** After the fork, the node reads the parent's last batch at or below `at` (`CellLifecycle::cut_time`) and the act answers it beside the outcome; at position zero there is none.
  A batch at or below a fork's position stays, so a re-driven retry answers the same time.
- **Ids to names.** `named/<cell>/<db> = {name, loss?, fork_decision?, succeeds?}` is a reverse index of `name/`: a hint, never
  authority. The control process writes it only after `name/<pool>/<name>` binds the database (an adapter or admin
  create, fork, kept fork, or declared-loss successor), and `name_database` writes nothing when the name does not bind
  it; a record naming another name is repaired. Every reader confirms the hint: it follows `route/<cell>/<name>` to the pool and
  reads `name/<pool>/<name>`, which must bind the id. A stale entry (a crash between the bind and the `named/` write,
  a rebind, a drop) resolves to `Gone`, never to the name. A crash before the `named/` write is repaired by the retry's
  re-drive, which finds the name bound and writes it.
- **A declared loss is recorded before it is sealed.** The control process drives it in two acts with a successor `D′` it plans (`lifecycle_api::declare_loss`, `Act::DeclareLost.step`).
  `Prepare` makes `D′` and answers the prefix it shares with `D`: the cut of `D′`'s birth root (`Storage::birth_cut`), a position and the system time of its last batch, none at position zero (`CellLifecycle::prepare_loss`).
  The control process writes `loss: {successor, surviving, stage: pending}` into `D`'s `named/` record and `succeeds: D` into `D′`'s, then `Seal` seals `D` lost to `D′` and moves the name (`CellLifecycle::seal_loss`).
  Then `D`'s kept fork decision moves to `D′`, whose drop deletes it, and the loss becomes `decided`.
  Both acts repeat: a retried declaration prepares and seals the same `D′` again, and one that finds the name already on `D′` finds `D` through `succeeds` and decides its loss.
  A seal refused `rtdb.multi/not-lost`, or `rtdb.multi/loss-successor-ended` when `D′`'s `fork` timer ended it first, forgets the pending loss and `D′`'s `named/` record; the node has ended `D′` and armed its disposal.
- **Planned ids.** A create, fork or kept fork's database id is chosen before it acts and recorded under its retry
  key (`CellLifecycle::{create_as, fork_as, restore_as}`, `Act::{Create, Fork}.db`, `Act::Restore.kept`). A repeat
  finds the head and the name its earlier attempt made and finishes it. A planned head its timer already ended
  refuses `rtdb.multi/planned-ended`; that attempt made nothing, so the API plans a new id and drives once more.
- **Fork at a position.** `ForkRequest.at` is a commit position. `Act::Fork.at_position` reaches the seam as
  `ForkAt::Position`; the node forks from the newest root that reaches the position (a retained root, or the head's
  after a flush), read as of the system time of the batch there, and refuses `rtdb/history-window` below the parent's
  restorable range, before the child exists.
- **Restore marker.** `Writer::restore_to` and `Storage::cold_restore` answer the fold's newest restore as
  `RestoreMark{cap, at}` (`rtdb_fold::meta::Restore{position, at}`), carried in `Acted.restored` to
  `RestoreDone.restored`. A restore that undoes nothing (at or past the head's time) succeeds idempotently with
  `RestoreDone` and no marker.

**Retry keys, per principal.** Before acting, a request arms `due/<cell>/retry/<hh>/<at>/<principal>.<key>` and then
stores the create-only `retry/<cell>/<hh>/<principal digest>/<key>` (timer before decision): the hex SHA-256 of the
verb and request (retry key aside), the planned database, and, once decided, the encoded reply. The same key and
request answers the recorded reply, or re-drives an unfinished one with its planned database. Another request under
the key is refused `rtdb.multi/retry-key-reused`, `KeyConflict` on the wire. Undecided replies (`Unavailable`,
`Overloaded`, `Redirect`, `NotWriter`) are not recorded. The control process lists the 256 retry prefixes every
5 minutes and deletes records whose timer is due, 24 hours after the request (`lifecycle_api::RETRY_FOR`): record
first, then timer.

**A fork's decision is kept.** A `Forked` reply is recorded with `kept: true` in the same CAS, once the child's `named/` record names the retry record (`fork_decision`); a pointer that cannot be written leaves the record unkept, so a kept record always has one.
A fired timer leaves a kept record and deletes only itself, so the key answers the same `Forked` (child id and parent cut with its time) for the child's life.
The child's drop, by the adapter or the admin API, deletes the record its `named/` names; the key then holds no decision, as an expired key holds none.
A drop that stopped before deleting it is finished by any later drop of the id that finds it `Gone{DROPPED}` or `Gone{REBOUND}`, and by an admin drop of a name already `Dropped{db}` (`lifecycle_api::drop_named`).
A lost child's decision moves to its successor when the loss is decided, and the successor's drop deletes it; a pool move keeps the id, so the record stays found.
`ForkRequest.mode = REPLAY_ONLY` changes nothing: it answers the decision the key holds, `NoDecision` when it holds none, `KeyConflict` when it holds another request's, and `Unavailable` while an earlier attempt may still be deciding.
The mode is not part of the request's digest; an unknown mode is refused `Unsupported{mode}`.

**Outcomes.** `Created` is `Created`. `Redirect{writer}` is `Redirect{node, addr}` of the writer's member.
`Elsewhere{pool}` is `Gone{MOVED, rescope.pool}`. A database whose `named/` record keeps a decided loss is `Gone{LOST,
rescope.database_id = successor, rescope.surviving_prefix}`, whatever the name binds since; `surviving_prefix` is a
`Cut` of the lost database. A pending loss answers the same once the name binds the successor, or binds the ended
database itself, since only the seal does either. Otherwise `Gone` reads the name: `Gone{REBOUND}` to another database it binds;
`Gone{MOVED}` for a moved name; otherwise `Gone{DROPPED}`. An id `named/` does not know is `Gone` with no cause. A
repeated drop that finds its database dropped answers `Dropped`. Anomalies map through
`rtdb_adapter_server::protocol::anomaly_refusal`, then `rtdb/name-taken` and forbidden requests to `Forbidden` (a taken name moves to
`Refusal.name_taken = 38` once the proto has it: `TODO(name_taken)`), incorrect ones (a window
past the tier's cap) to `Unsupported{feature: <code>}`, and the rest to `Unavailable`.

**`Verdict::WriterActive` is retired.** `Gone` no longer means "restored", since a restore is in place and keeps the
database's id, so ingress's writer backoff (`IngressOptions::{writer_retries, backoff}`) went with it.

**IAM delta for the control role** (registers bucket; the Terraform is separate):
- `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject` on `retry/<cell>/*` and `due/<cell>/retry/*`;
- `s3:GetObject` and `s3:PutObject` on `named/<cell>/*`;
- `s3:ListBucket` with `s3:prefix` `due/<cell>/retry/*`.

The control role already reads `name/` and `member/` and writes `route/`. Nodes need nothing new.

**Open.**
- The Flight router hook: `rtdb_flight_sql`'s adapter routes have no lifecycle entry yet. The node needs one that calls
  `lifecycle_exchange` over `LifecycleRelay::new(dialer, control_addr).bind(principal)`, and `rtdb-multi node` needs
  the control process's address. Both are the storage session's (`flight-sql`, `server/src/runtime.rs`).
- `ChangesRestored.cap_time_micros` is absent until storage's restore result exposes the cap's system time
  (`TODO(restore cap time)` in `agent.rs`).
- A taken name answers `Forbidden` until `Refusal.name_taken = 38` is on main (`TODO(name_taken)`). A window past the
  tier's cap stays `Unsupported{rtdb.multi/history-window}`.
- `rtdb_adapter`'s `validate::restore_done` still requires a marker, so a no-op restore's `RestoreDone` is refused
  `Status::internal` until the adapter accepts an absent marker.

## Crate map

| Crate | Role | Depends on (control plane) |
| --- | --- | --- |
| `rtdb-identity` | P6: node key, certificate, trust, renewal standing, issuance | none |
| `rtdb-identity-issuer` | P6: the issuance function's Lambda runtime (`bootstrap`) | `rtdb-identity` (`aws`) |
| `rtdb-directory` | The registers (`route/`, `name/`, `member/`, `due/`) on a `ConditionalStore` | none |
| the writer-session crate (since removed) | The writer session Kafka replication's writer driver runs | none |
| `rtdb-logkeeper` | P1 adapter: the `log::Log` mirror and its pass-through to Logkeeper's r4 log | `rtdb-identity`, Logkeeper `main` |
| `rtdb_types::lineage` | `LineageDbId`, `Digest`, `validate_deployment_name` | none |
| `rtdb-crypt` | P5 `BucketKeyService` (plus the old `Kms`/`LocalKms` storage still uses) | none |
| `rtdb-multi` | Processes `node`, `worker`, `ingress`, `control`: agent, relay, ingress, the cell lifecycle, the admin API, the adapter's lifecycle actions | all of the above, plus `rtdb-db`, `rtdb-node`, `rtdb-server` |
| `rtdb-simulation` | Session splice simulation | `rtdb-multi` |

## Names storage must adopt (rtdb-3c)

The control plane calls storage only through these names.
Those marked *new* do not exist yet.

```rust
// rtdb_writer::MultiDatabase
pub async fn park(&mut self) -> Result<Parked>;                       // dev/doc/bounded-writer-cutover.md §6
pub async fn open_writer(&mut self, won: Won) -> Result<Pos>;         // §6.1
pub async fn retained_root(&mut self, at: Option<u64>) -> Result<(u64, rtdb_types::lineage::Digest)>;   // landed: held 15 min, else rtdb/basis-retired
pub async fn fork(&mut self, child: rtdb_types::lineage::LineageDbId, at: u64) -> Result<(u64, rtdb_types::lineage::Digest)>;   // landed: marker + Fork{child, at, root}; rtdb/fork-conflict
pub async fn set_history_window(&mut self, window: Duration) -> Result<()>;   // landed: writer only; rtdb.multi/history-window past 35 d
pub fn history_window(&self) -> Duration;                                     // landed: the head's fold
pub fn history_floor(&self) -> Timestamp;                                     // landed: the readable floor
pub async fn basis_time(&self, basis: rtdb_types::rtdb_v1::Basis) -> Result<Timestamp>;   // landed: Restore{cut} maps its root's through to a time
pub async fn restore_to(&mut self, as_of: Timestamp, keep_undone: bool) -> Result<Restored>;   // new (seams round 32): in place, appends Restored with the masking bit
pub fn last_restored(&self) -> Option<Restored>;                              // new (seams round 32): the head's last Restored, for idempotence
pub struct Restored { pub cap: Timestamp, pub at: u64, pub root: rtdb_types::lineage::Digest, pub kept: Option<Uuid> }   // new: kept = the keep_undone fork
pub fn retained_roots(&self) -> Vec<RetainedRoot>;                            // new: read only, newest first, the set newest_retained_publish chooses from
pub struct RetainedRoot { pub through: u64, pub root: rtdb_types::lineage::Digest, pub t_through: Timestamp, pub kind: RetainedKind }   // new
pub enum RetainedKind { Head, Recovery, Held }                                // new: the newest RootPublish, a recovery root, kept only by a Hold

// rtdb_writer::DomainStorage (landed): one storage domain's objects and keys, rooted at data/<domain>/
pub fn new(domain: DomainId, store: Arc<dyn ObjectStore>, keys: Arc<dyn KeyService>, options: DomainOptions) -> Self;
pub fn domain(&self) -> DomainId;                                                                 // = rtdb_keys::storage::crypt::StorageDomain
pub async fn writer_database(&self, db_id: Uuid, signer: Arc<dyn rtdb_identity::Signer>) -> Result<MultiDatabase>;   // seated by open_writer(Won)
pub async fn scratch(&self, db_id: Uuid) -> Result<MultiDatabase>;                                   // never claims or appends
pub async fn dispose(&self, db_id: Uuid) -> Result<()>;                                              // tombstones the roots, idempotent
pub async fn newest_root(&self, db: Uuid) -> Result<Option<ColdImage>>;                            // a cut root or the birth ForkRoot
pub async fn lost_successor(&self, from: Uuid) -> Result<Option<Uuid>>;                            // lost/<from>
pub async fn collect_disposed(&self, db_id: Uuid) -> Result<DisposalProgress>;                       // Remaining{until: Timestamp} | Gone; rtdb/not-disposed
pub async fn collect(&self) -> Result<Collected>;                                                 // run on nodes; duplicate-safe
pub async fn serve_jobs(&self, listener: TcpListener, tls: Arc<rustls::ServerConfig>, cancel: CancellationToken) -> Result<()>;   // workers

// rtdb_writer::JobDispatcher (landed): one per node
pub fn new(storage: DomainStorage, directory: Arc<dyn WorkerDirectory>, tls: Arc<rustls::ClientConfig>) -> Self;

// rtdb_host::domain (landed): the ledger cipher is derived inside storage, from the domain KeyService
pub async fn domain_storage(configuration: &NodeConfiguration, scope: &rtdb_identity::Scope, memory: &Arc<MemoryBudget>, cache: Option<&Arc<DiskCache>>) -> Result<rtdb_writer::DomainStorage>;

// rtdb_session::serving::MultiServing (landed)
pub fn database(&self) -> &Arc<tokio::sync::Mutex<MultiDatabase>>;
pub async fn park(&self) -> Result<Parked>;                                            // stops the job loop, then parks
pub async fn shutdown_writer(&self) -> Result<()>;                                     // stops the job loop and the writer
pub async fn run_jobs(&self, dispatcher: Arc<JobDispatcher>, every: Duration) -> Result<()>;   // refuses unless writer
```

`Won` carries the head register `rtdb_log::keeper::log::Log` the writer won its seal on.
Install refusals must carry `rtdb.fold/install-refused` (deterministic, quarantines) or `rtdb.fold/format-unsupported` (redirects).
The agent also relies on these existing `rtdb_node` and `rtdb_server` items:

- `rtdb_session::node_runtime::Node::{try_reserve_placed_open, attach_multi, detach_local, catalog().detached, memory, cancellation}`;
- `MultiServing::new`, `MultiServing::confirm_linearizable`, `NOT_HELD` and `WORKER_STACK_BYTES`;
- `rtdb_server::{PlacedOptions, ServerDriver::open_placed_application, NodeConfiguration::from_hosted_yaml}`.

`ApplicationPlacement.directory_epoch` now carries the writer epoch, so storage may rename it.

### Deleted names that survive in storage crates

These were not edited. Each listed file still uses the named mechanism, and rtdb-3c's cutover removes it:

- **rtdb-db:**
  - `placement.rs` (`WriterAssignment`, `Rendezvous`, `Assigned`) and its re-export in `lib.rs`;
  - in `multi.rs`: `tick` and `next_deadline` over `&dyn WriterAssignment`, the `Lease`/`candidate` fields, and `MultiDatabase::new(Arc<dyn Log>, Kms)`;
  - `change_writer_grant`/`GrantChange` in `multi/ordered_writer.rs` and `log.rs`;
  - the `Repointed` assignment in `multi/tests.rs`;
  - `rtdb_lineage::{ApplicationStream, SignedApplicationCut, HandoffFence, SignedInstallationAnchor}` in `multi.rs`, `multi/handoff.rs`, `multi/retirement.rs`, `replay.rs`, `backup*`;
  - the old `Directory`/`MemoryDirectory` in `multi/tests/dst/checkpoint_handoff.rs`.
- **rtdb-node:** `multi_serving.rs` `tick`, `tick_starting_writer` and `next_deadline` over [`&dyn WriterAssignment`](https://github.com/bijectionhq/rtdb/blob/2b85246b9c6e4f9d108d6487b8eecd5861e1bc95/rust/crates/db/src/placement.rs#L40).
- **rtdb-replication:**
  - `driver/kafka_fold.rs` tests use `Guard::None`, `Plan::Claim{guard, expect}` and `Effect::Claim{epoch, guard}`. They should become `Plan::Claim` and `Effect::Claim{epoch}`.
  - `driver/writer_session.rs` must adopt the writer epoch port: `release(epoch, to)`, `head_lin -> HeadView`, and `Plan::{Claim, Release{to, retire}}`.
- **rtdb-server (storage paths):**
  - `multi.rs`: the development Multi runtime, which still uses `WriterAssignment`, `FileKms`, `rtdb_stream_log::{Identity, reference}` and `admin_client`;
  - `config/log.rs`: `LogBinding`, `LogTrustAnchor` and the root-stream text;
  - `FileKms` in `resources.rs`, `standalone.rs` and `main.rs`;
  - `portable_backup/*`;
  - the receiver clock under `config/` and in `runtime.rs`.
    Signed time is now `Keepers::stamp`.
- **rtdb-flight-sql:** `FileKms` in `v1/original_family_landing/vault.rs`, the receiver-clock uses, and the `DeploymentAdmin` service behind `rtdb admin`. The `rtdb admin` command is kept until that service goes.
- **rtdb-store:** `FileKms` in `replica_binding.rs`, the replicated vault. It moves to `BucketKeyService`.

## Known compile risks

1. **Logkeeper pin.** `journal-contract`, `journal-history` and `logkeeper` are pinned to `branch = "main"`. Logkeeper `origin/main` does not yet carry `CONTRACT.md` revision 2:
   - `NodeId`, `View.{writer_node, released, released_to, writer_scope}`;
   - `Placement`/`extend`, `end(dispose)`, `release(to)` and `DbLogError::Unauthorized`;
   - `GenesisSpec` scopes.

   Revision 2 exists only in the local Logkeeper worktree, so the adapter does not compile until it is pushed.
2. **Logkeeper names the adapter assumes:**
   - `stream::writer::Keepers::{connect, stamp}`;
   - `stream::transport::NodeIdentity::new(chain, key, RootCertStore)`;
   - `stream::testing::next::{Cluster, Options, Call, Fault, FaultLog}` and `stream::testing::dst`;
   - `journal_history::stamp::*`.

   `RootCertStore` must be the same `rustls` 0.23 that RTDB patches in from `vendor/rustls`.
3. **Storage names.** `Agent::install` calls `MultiServing::new(database, memory)`; `main` takes a third `buffers: Arc<BufferPool>`, and neither `DomainStorage` nor `Node` exposes the pool.
   Storage is also expected to change `DomainStorage::writer_database(db_id, log, epoch, signer)`; the node will pass `identity.signer()` (`rtdb_identity::Signer`) once it lands.
4. **Storage crates.** The storage crates listed above do not compile until rtdb-3c finishes. This includes `server/src/multi.rs`, which `rtdb-multi` links through `rtdb-server`.
5. **Cargo.lock.** It must be regenerated: it lacks `rtdb-identity-issuer`, `rtdb-identity`, `aws-sdk-kms` and `aws-sdk-acmpca`, and still lists `rtdb-keystore-file` and the removed dependencies. `aws-sdk-acmpca` is not in the local cache, so the `aws` feature needs network access on its first build.
6. **Verus.** Areas in `verification/verus` name deleted writer epoch functions: `takeover_policy` (`choose`), `activation` (`fresh`, `drained`, `at_inspected_head`) and `writer_session` (`accepts_committed`). This change does not touch `verification/`.
7. **Unchecked code.** Peer frames nest an internally tagged `application::Request` inside the externally tagged `peer::Request`. `tokio` is assumed to have the `net`, `signal` and `macros` features through the workspace.

## Known functional gaps

- **Renewal of other chain copies.** Only the keepers' transport registers an install hook. Any other consumer that copies the chain at startup, rather than reading `NodeIdentity` at each handshake, keeps the old chain until it reconnects.
- **In-place restore waits for storage round 32.** `MultiDatabase::restore_to` and `last_restored` are not on `main`; `agent.rs` is written against the expected shape behind one `TODO(storage round 32)`.
- **`keep_undone` forks have no name.** The kept database id is reported in `Outcome::Restored` only. Binding it to a caller-chosen name (`keep_as`) through the create path needs its basis in storage's answer; until then nothing arms its `detach` or `dispose`, so an unwanted kept fork is a storage leak (`TODO(keep_as)` in `lifecycle.rs`).
- **A restore drops the holding.** The writer releases after `Restored`, so open sessions reconnect and the next activation reinstalls the restored head.
- **Items written as `restoring`.** A name item left in the old `Restoring` state no longer deserializes. None should exist before the cutover runs.
- **History-window and restore-point requests: closed.** They are admin requests again (`78fc1c7b65`), bounded by the
  route's tier (see "The tier (O7), on the route").
- **Workers occupy ring slots.** `rank` reads `k` ring members and then drops workers, so a pool with many workers
  ranks fewer than `k` nodes for some databases.
- **A wake for a moved descendant is a no-op.** The waker arms a timer in the node's own pool; a descendant moved to
  another pool has a head that is `End{successor}` there, and the parent's next reclaim pass asks again.
- **History windows of names bound before O7.** The window is written to the log only before a name goes `Live` and by `SetHistoryWindow`. A name that was already `Live` before this change has `history_window_secs = None` and a log window of zero, which keeps no history, until someone sends it `SetHistoryWindow`. A one-off sweep over the existing names would close this gap. Fork children that were woken first by their `detach` item are no longer a gap: they are bound only after their window is applied.
- **Erasure deadlines after a crash.** The commit-time arm closes the window in which an obligation could arise after the last tend and be lost to a crash. The gap remains only when that arm fails. Storage then raises `rtdb_obligation_arm_failed` and still acknowledges the commit, and `tend` (every `TEND_EVERY`) is the backstop. A crash before the next tend leaves the obligation unarmed until something next activates the database. Overlapping arms (two commit-time arms, or one beside `tend` or a park) no longer leave an older set's times in the table: each write is conditioned on its fold's `through`, so the newest fold wins whichever lands last.
- **Pool moves.** A move does not check that both pools share a storage domain. The lifecycle cannot map a pool to its domain.
- **Scripts and docs.** `rust/bench/*recovery*.py`, [the former planned-move benchmark](https://github.com/bijectionhq/rtdb/blob/31661251d5074a4617c783b184c94d58be6be7ed/rust/bench/local_planned_moves.py), `rust/README.adoc` and `aws/terraform/rtdb-cluster/README.adoc` still name removed CLI commands. The superseded design docs are marked as such.

## Writer equivocation quarantine

When Logkeeper reports writer equivocation, RTDB withdraws the writer and records the incident in `quarantine/<cell>/<db>`.
The original write still has an unknown outcome.
New write attempts are refused with `rtdb/writer-quarantined` or the adapter's `WriterQuarantined` reason, and ordinary activation and recovery stop.
An operator can send `{"operation":"read_quarantine","name":"orders"}` to the control process to read the incident, including its canonical segment genesis and the available seals.
Recovery can continue only once the held chain is verified and the head can exclude records past that bound.
The writer asks Logkeeper to verify the held seal chain on a quorum and records the inclusive cut when it succeeds.
To accept the verified history, send `accept_quarantine` with the database name, its `db` from `read_quarantine`, and the canonical held `seal` bytes.
RTDB checks that the exact cut and chain are the predecessor of the replacement writer before clearing write admission.
The current Logkeeper authority can install that successor when the verified bound is also the fenced end.
When the fence reaches a different end or chain, the database stays quarantined.
A `drop` can end a quarantined database without opening a writer or folding its tail.
Keeper disposal stays pending while a rootless terminal head retains the segment.
The deployment delete API refuses an erasure receipt for an active quarantine.
