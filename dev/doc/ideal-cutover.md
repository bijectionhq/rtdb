# IDEAL draft 4 erasure cutover

Status: adopted by the owner on 2026-12-03 as a hard cutover, with no backward compatibility.
Governing design: Logkeeper `endgame-ideal/IDEAL.md` draft 4, §1 (laws), §3–§7 and §12 (vocabulary).
The erasure boundary (`verification/kernel/6-erasure.md`) and `allium/rtdb-multi.allium` carry the settled behaviour; this file records progress.
Nothing in this programme has been built or run yet; every commit is marked unverified.

## Step 1: keyrings (§6.1)

### Landed

- `keyhome`, now in the Logkeeper workspace (`bijectionhq/logkeeper` `keyhome/`), pinned at `dda679a9` with the contract crates.
- `KeyHome`: two unversioned buckets under `keys/<domain>/`; every write and tombstone is acknowledged only once both buckets acknowledge it.
- Nothing in the key home is deleted: a tombstone overwrites retired key material, and a tombstoned name refuses `Punctured` and is never created again.
- `LineageSecrets`: one random key per fork family, leased for at most `L_KEY` on a boot-time clock.
  Hosted nodes derive the wrapping key locally from the lineage identity and its birth pool's KEK.
  The envelope names the birth cell and pool, so a same-domain move can reopen it after the origin pool stops running.
- The lineage KEK is created under `lineage-kek/<cell>/<pool>` in both unversioned key-home buckets and wrapped by the domain KMS key.
  Each process shares the first successful unwrap for that pool for its lifetime.
  Disposal still destroys the independently generated family key record in both buckets.
- `LineageSecrets::lineage_secret`: a family-wide secret derived from the lineage key, for keyed iids.
- `Keyring`: a GGM cover over `(object, page)` leaves at 16 + 16 bits, successors and punctures, sealed under the lineage key; `Keyrings::update` merges from a fresh re-read.
- `PageKey::seal_key(salt)`: a key per sealing of a page, so counter nonces never repeat under one key.
- `KeyHomeEpochKeys`: the keepers' epoch keys, for logkeeper-04.
- `ObjectKey::new` refuses a first segment of `keys`, so no data-store path can name key material.

- Every unit is sealed under a publication keyring (`storage/src/sealing/keyrings.rs`): one per flush `Publish` per table, per root's catalog pages, per job's outputs and per erasure notice with its pages.
- A writer creates its publication's keyring, create-only, before the first object it covers is uploaded, assigns object ordinals in upload order, and records every object's name in the keyring in one update (`PublicationKeys::publish`) before it appends the `Publish` or `RootPublish` that names them; a keyring that fails to record them fails the publication with nothing appended.
- Unit format 2: a unit's header names its fork family's `LineageId`, its keyring and its object ordinal, and each 64 KiB frame is a page of that object, sealed under `seal_key` of its page key and bound to the unit's name; a unit past 4 GiB is refused. Writer format 4 registers it.
- `FoldMeta` carries its fork family's lineage; a fork child seals under its parent's lineage, in keyrings of its own, and `kernel::ForkEdge` names the fork's predecessor.
- An `RootPublish` names no keys, and a reader finds each unit's keyring from the unit's header.
- Upload tags name the keyring their object is sealed under; collection retires a keyring once it has deleted every object the keyring covers, and a disposed eraser's notices go, with their keyrings, once their database is disposed and childless.
- Export manifests list the keyrings their files are sealed under.
- Plaintext caches expire with the keyring lease they were decrypted under.
- The server opens the key home on the media its key service names: `FileKeyBucket` and `FileKms` under the configured path for `files`, and two `ObjectStoreBucket`s under `AwsKms` for `buckets`.

### Deleted

- `UnitKeys`, `unit-keys/` and per-generation unit sealing.
- `RootPublish.keys`, the per-generation counts read out of file descriptors and the page generations a top page recorded.
- Catalog page re-sealing, `JobKind::Rewrite` and the catalog-only roots that drained a retired generation.
- A job's key generation (`JobRoot.generation`) and the registry's per-root key list.

Step 1b, done in part 4b, unverified:

- Custody group keys live in the key home at `lineage/<lineage>/custody/<origin>/<group>`, sealed under the fork family's lineage key, so every fork reads an inherited group under one key.
  The origin's writer revokes a group by writing a tombstone in both buckets once its revocation commits, retried at the next writer start or reclaim pass; a child cannot revoke a group it inherited.
- Log records are sealed under the keepers' daily epoch key of the appending pool (`KeyHomeEpochKeys`), narrowed to the database by HKDF, and name the pool and day they are sealed under (`db/src/log/epoch_keys.rs`).
- Token keys still use `crypt::KeyService`, at generation 1 and never rotated; nothing else does in Multi.

## Step 2: footprints and successors

Done on `eg-w4/keyring` (part 4a), unverified.

- The erasure scope: an erase admitted at system time `t_e` in database D covers every version with system time at or below `t_e`, in D and in every descendant of D, a descendant's own post-fork versions included.
  A version written after `t_e`, anywhere, is new data.
- Each page kind declares a locator (`erasure/src/footprint.rs`): data, metadata and artefacts by the file summary's `iid` prefix range and earliest system time; catalog pages and roots never, since they are value-free.
- A data file's pages are its Arrow IPC blocks, so a successor replaces one page: it is recorded on the erased page's own leaf, names a page of a patch unit under `data/<domain>/patches/<issuer>/` of the same plaintext length, and is scoped to the issuer; one on the first page of the file's metadata names the metadata rebuilt over the patched pages (`dev/doc/erase-page-patch.md`).
- `BoundedCatalog::tries` follows the successors scoped to the reading database or any ancestor of it; the catalog keeps naming the file it published.
- The erase job (`erasure/src/passes/erasure.rs`, `Collector::run_erasures`) runs from D's Erasure timer on D's pool nodes.
  It reads roots in the issuer's scope, patches the pages the locators reach, and records successors by compare-and-swap.
  It touches no head, name, seal or wake, and wakes no database.

Part 4a2, unverified:

- Coverage is per database and per root (`erase-ledger/covered/<issuer>/<position>/<database>/<through>`), replacing the terminal `.settled` marker, so a descendant's flush that lands after a pass is walked by the next.
- The job's uploads are tagged under the issuer's registered writer epoch; a pass fenced by a later head records nothing.
- Puncture is by reachability: an object no root outside the issuer's subtree reaches, registered and pinned roots included.
- A declared loss joins its successor's family, both in the subtree and in each database's lineage chain.
- A keyring `Successor` records the issuer's writer epoch the erase job ran under (keyring format 2), and collection never deletes a patch by its tag: a swap can name it after the writer epoch ended.
- The erase job walks every root a member's registry names beside its newest, since a drop retires the table's files from the newest root's slot (`TableCat::retire` clears its live files and keeps only their lifetimes) while an older retained root still reads them.
- A lineage's losses are read one `lost/<db_id>` key at a time, from the database and its ancestors and each successor found, never by listing the domain's losses: a successor is a fork of what it succeeds, so its predecessor is already an ancestor.
- A successor rewrite is a `SuccessorJob`; `Replacement::of` refuses a split, and a replacement names no derived files.
- `BoundedCatalog::resident_tries` answers nothing for a catalog whose reader follows successors, so no sync path shows a replaced file.

Part 4a3, unverified:

- `rtdb_fold_core::erase_mask::LineageErasures`, carried on every snapshot, maps each erased `(table, iid)` of a database's lineage chain to its latest `t_e`; the chain is the database, its ancestors and the lost database ids each succeeds, every ledger read whole.
- `MultiDatabase` caches the chain's ledgers (`LedgerReads`) and re-reads them at a fresh read and at each flush cut; the scan, point reads, ranked search verification and a transaction's read set skip what they hide.
- A flush cut masks what they hide as payload-free erases (`FrozenLive::masking_erased`).
- A job request records its `LedgerMark`; compactions drop the chain's erases by system time (`CompactionJob::scoped_erases`), and `accept_job` and the dispatcher refuse a result the ledgers have overtaken.
- A root holding versions masked under an older ledger state is covered by its own writer at publish (`MultiDatabase::cover_unrooted`), in place of re-arming the issuer's timer.
- `LineageSuccessors::of`, and so `Catalogs::following`, follows declared losses.
- keyhome's `LineageKeys` is `LineageSecrets`; `rtdb_unit_store::crypt::lineage_secrets::KeyHomeLineageSecrets` resolves a database directly to its fork family's founder from its create-only `family/<db>` birth record and reads that family's secret from the key home.

Still open:

- Search runs held in a `SearchManifest` outside the catalog's descriptors are neither replaced nor punctured.
- The fence between collection and an erase pass's keyring compare-and-swap when a later writer epoch registers between its writer epoch check and the swap.
- A transaction's own resolver reads the pipeline head without the lineage erasures; its read set applies them, its constraint checks do not.

## Step 3: notice machinery deleted

Done on `eg-w4/keyring` (part 4a), unverified.
Erasure notices, notice pages, `NoticeApplied`, notice cursors' readers, descendant wakes and the condemned-copies ledger are deleted.
Each database keeps an erase ledger (`db/src/domain/erase_ledger.rs`): one sealed, create-only entry per erase, naming its subjects' `iid`s, `t_e` and `erase_by`.
`Ancestor.applied`, `Ancestor.start` and `SuccessorCursor` are deleted with them (part 4b).

## Step 4: puncture replaces generation destroy

Done on `eg-w4/keyring` (parts 4a and 4b), unverified.
The erase job punctures, in the same compare-and-swap as the successor, every object of a replaced file that only the issuer's subtree reads, and reports a puncture landing after `erase_by − L_KEY`.
Collection punctures each object it deletes in its keyring and retires a keyring left with no stored object (`puncture_retired`).

Part 4b deleted:

- Key rotation (`db/src/multi/rotation.rs`), key reclamation (`key_reclaim.rs`), and the `KeyRotate`, `KeyRetirement`, `GrantAnchor` and `GrantKey` log records with the fold's grants; an erase is armed by an `EraseRecorded` record once its erase-ledger entry is written.
- The key ledger with its sessions (`storage/src/reclaim/key_ledger.rs`), the ledger key, grant signatures, `retiredGenerationGrace` and the `data/<domain>/ledger` and `unit-keys/` key families.
- The erasure observer and its `rtdb_erasure_forced_unreadable_total` metric, and `ReclaimedKeys.retired_generation` and `forced_unreadable`.
- `σ_cat`'s armed key generations: it is `rtdb.fold.catalog.v2`, in the Lean model as in the code.
- The `Erasure` due item's wake: it runs the erase job and wakes no database.

The classic engine keeps `storage::reclaim`'s reclamation ledger and deletion gate, which its Kafka trim and sealed stores still use.

An erase is refused `Overloaded{erase}` while more than `MultiOptions::erase_backlog` (default 64) of the database's erases wait for their erase job.
A database's read of its chain's erase ledgers, and a job's, is bounded by `erase_ledger_bytes` (`DEFAULT_ERASE_LEDGER_BYTES`, 64 MiB), at `SUBJECT_BYTES` (64) an erased iid; past it a refresh refuses `Overloaded{erase}`.

Nodes keep recently used founder lookups and parent roots in bounded LRU caches.
A founder cache miss follows the birth records, and a parent root cache miss uses the root objects or the current head.
A database's `family/<db>` birth record goes with its lineage manifest once it is disposed and childless; databases born before birth records existed get none, since nothing backfills them.

## Step 5: verified erasure

Not started.

## Step 6: family-wide erase

The adapter's `FAMILY` erase is the lineage root's ordinary erase: its erase job's subtree is the root's descendants, the whole family, and every fork reads the root's ledger by reference.
Only the lineage root may issue one, or the declared successor of a lost root, every ancestor of which was declared lost and succeeded by it; any other database is refused `rtdb/erase-family-forbidden`.
A byte-range erase resolves its ranges to the keys present at the latest cut, reading at most `PREDICATE_READ_BYTES` (64 MiB), and a retry whose key already has a receipt returns it.

## Store reader leases

Each writer keeps its database's Store receipts and in-flight reads and watches in memory for up to one hour.
A held turn inherits its receipt's retention floor and deadline, including after the receipt is released.
Admission, release, receiver drain and expiry use the database's lease registry.
The writer appends only the aggregate reader floor with a root publication.
It records the resulting unpinned history floor, without folding history pins into `reader_lease_floor`, so an expired pin releases roots on collection without a log write while live pins still hold the floor.
The effective compaction horizon and root retirement also respect the database's scoped holds and live history pins.
Collection uses the published aggregate to protect roots until another flush publishes a newer floor.
A parked database incurs storage retention for this purpose.

A successor writer takes the newest root's aggregate floor through a grace period of one full lease term.
A lease already live when that root was published contributed its floor, and a later lease started at or above that root's history floor.
The old writer computed each deadline from a keeper lower bound sampled before confirming its fenced prefix.
The successor starts grace at a keeper upper bound sampled after takeover and ends it when a keeper lower bound reaches that bound plus the maximum TTL.
This covers every outstanding predecessor lease, including one admitted after the last flush.
The successor defers advancing Store position purges during grace because the aggregate contains only a time floor.
Clients acquire a fresh receipt at their retained basis when the writer changes.

## The Logkeeper log adapter

`rtdb_log::keeper::log::logkeeper` implements RTDB's `Log` mirror as a pass-through to Logkeeper's r4 `LogApi` (`next::log`, pinned at Logkeeper `b14c9c1d`), which Logkeeper's `Log` implements.
It adds only the `DbRef` around a `DbId`, from the `{cell, pool}` a handle is bound to.
Segment geneses, ids, members, loss evidence and `Appended` are Logkeeper's own types, re-exported by the mirror, so a segment id is always the digest of Logkeeper's canonical genesis bytes.
`LogTier` hands out one handle per pool for the process's life, because Logkeeper's `Log` keeps the writer state of the segments its own seal installed.

Error mapping is one to one, with one exception.
A keeper's `Trimmed { floor }` names the highest trimmed position, and RTDB's names the first position a read still returns, so the adapter adds one.
An append to a segment the keepers expired is refused `Expired` and sets `needs_reseal`; the writer reads it as a fence and self-seals.
`drop_segment` refuses `NotFenced`, or `Needed { through }` while the head, its predecessor chain or the newest root's `through` still reaches the segment; the writer's epoch trim stops at the first `Needed`.
A failover's walk checks each predecessor end against the seal its writer signed and the fence certificate under the cell CA (`log::continues`), and `MemoryLog` signs the seals it records and its keepers' fence replies with test identities.
Every reader of a `Cold` or `End` head checks its `RootBasis` (`rtdb_log::checked_head`, Logkeeper's `Head::check_basis`) under `Log::verifier`, so a head stripped of its basis, or a minority certificate on a head that declares no loss, is refused `rtdb/fence-certificate`.
RTDB's root bytes carry no chain digest and no basis: the head's are the one copy (root format 5).
A cold restore's seal names the leaf digest of the record it folds, so Logkeeper's `Reroot` basis checks its `through` and chain against the parked root's.
A declared loss whose fence still reaches a quorum is refused `NotLost` and writes nothing; the segment stays fenced, and a loss is declared of a `Hot` head only.
A pool move's `adopt` passes the old `End`'s version as `after`, so the successor's head versions continue the old pool's; every compare-and-set raises a head's version by exactly one.
`Log::feed` reads a change feed back through the segment chain and answers `Feed::History { floor }` below it.

A database birth fixes an immutable ordered feed key, bound into every segment genesis.
Public head changes and completed suspensions and resumptions are published in the pool range containing that key.
A recoverable range intent precedes the authority CAS.
A successful CAS gets the next create-only entry, and any caller that finds an unfinished intent can finish it.
A busy range splits into children with independent counters once it reaches 16,384 transitions and has seen distinct keys.
Each range retains its newest 8,192 entries and its split tail.
Pool watches merge these ranges with filtered keeper advances, checking a cell-role feed grant on each change and coalescing changes by database.
The pool-level RootsRotated lifecycle event names the pool and the version that every node installs in its grant trust-root cache.

The host wires it in `multi/src/logkeeper_logs.rs`.
- the keepers segments go on are chosen from the hints keepers publish under `hint/<cell>/` in the node's `--registers` store, of which the node re-reads only the leaves of its own hash points in each of its `--zones` every ten seconds (Logkeeper SCALE-v1.1 S6, S8), skipping draining keepers, and the mTLS transport reaches each at the address its hint names, with the node certificate;
- fence certificates verify under `transport::CaIdentityVerifier` over the `--trust` anchors, the cell CA that issues the keepers' certificates with the keeper role, so no key is configured per keeper;
- each pool's log signs the floors it attests (`Log::seal_floor`) with the node's own cell-CA identity (`LogTier::set_identity`), set again on renewal;
- the head registers live in the node's `--registers` store, under Logkeeper's `head/<pool>/<hh>/<db>` keys;
- `--q-cell-ms`, `--quota-bytes`, `--max-record-bytes` and `--log` become the `LogLimits` every handle reports, and `--q-cell-ms` is also the writer silence `q` the keepers use;
- the certificate renewal hook installs a renewed chain into the keepers' transport.

The log is pinned at Logkeeper `8163d0de` (log format 16, head v16, segment IDs v18 and wire `0xED`).
Keepers and nodes upgrade together because the feed key is mandatory in genesis and older encodings are refused.
`ParentRoots` (`writer/src/parent_roots.rs`) serves a fork parent's root objects to Logkeeper's synchronous `RootFetch`: from a cache of checked `Cold` heads, and otherwise from the parent's current head by a read bounded in time.
It is not installed yet; installing it is a `set_root_fetch` call once Logkeeper main carries one.

`--max-batch-bytes` is gone: r4 bounds an append by its record count alone.
Keepers expire an empty segment after their `[segments].segment_expiry_secs` (six hours by default), which must be at least 60 · q.
A node cannot read the keepers' value, so the check is the keeper's own at startup and the cluster module's `logkeeper.segment_expiry_secs` validation.
Funded writes and timed Store appends refuse with `rtdb/cell-limits-unset` on a log that names no limits.
A node whose keeper transport presents a key digest other than its certificate's refuses to start with `rtdb.multi/writer-key-mismatch`, since it would not recognise the heads it wins.

The conformance tests in `log/logkeeper/tests.rs` run each lifecycle scenario against `MemoryLog` and against the adapter over Logkeeper's in-process keepers.

## Pool due work

Each database or segment has a register holding its exact pending markers.
The pool queue orders invitations by time within a hash-prefix shard.
A full shard splits by the next hash bit, and old invitations remain available until their replacements are durable.
The ring ranks runners by shard, and each runner fires a bounded number of markers concurrently.
A failed fire schedules a replacement at the backoff time and carries forward the original payload and deadline.

A sourced database registers its cursor and pending Cold head version before park.
A pool observer advances one durable offset per upstream using a Kafka group or PostgreSQL logical slot.
The observer reads the offset-ordered subscription prefix only through the observed frontier and queues wakes for those head versions.
The database writer resumes ingestion from the folded cursor.

## Retained batch evidence

A segment with retained history publishes one sealed evidence pack before its key is released.
The pack stores the segment genesis, the original seals in batch order, a sparse index of batch ends and the frame digests in position order.
The writer accumulates frame digests during append and recovery.
The submit receipt's folded position identifies its original seal in the keeper's log or the pack, with no separate receipt object or receipt sweep.
The existing root registry publishes the fold's history floor for watch admission and collection.
Collection removes each pack once its end passes below the floor and removes every pack on disposal.


## Pool adapter ingress

A pool hostname is `<pool>.<cell domain>`.
Each client process uses one multiplexed HTTP/2 connection to a pool and supplies credentials, database name, database id and the applicable writer epoch with each exchange.
The edge reads the ClientHello to pick a pool and splices the original TLS stream to a member.
That member verifies the version 8 grant's capability chain against the pool's cached roots and matches the certificate thumbprint at every link that carries one.
Database admission checks the final scope against the immutable database id or feed key.
Head-feed delivery propagates root rotations, and the cache expires after 30 seconds if the node misses them.
A request carrying a newer root version refreshes the cache immediately.
The member serves reads from a local cell handle.
It relays writer exchanges over authenticated peer transport, preserving both the original certificate binding and the request's seal-evidence selection.
The writer holds the database only while a writer exchange is in flight.
A database reply carries the requested database id even when it reports a refusal.
Scope confirmation can resolve up to 1024 database ids from their durable heads without waking them.


A Subscribe exchange takes a database id, an exclusive starting cut and an optional resume cursor.
The authenticated pool feed supplies changes for the database's immutable feed key.
Changed reports the new committed cut, Rescoped reports new serving coordinates, and Ended closes the subscription when the database terminates.
Rescan asks the client to confirm a new starting cut when the feed window or a history discontinuity prevents resume.
A client persists the cursor after processing the corresponding event.
An open subscription owns no database residency or durable subscriber record.

## Named database deadlines

A caller chooses a case-sensitive role of 1 to 64 bytes of ASCII letters, digits, underscores or hyphens.
A set arms a role, a move replaces an armed role's deadline, and a cancellation disarms a role if armed.
A fire or cancellation frees the role for reuse.
A database can have 32 armed roles, and a set for a new role at capacity receives the definite refusal `LimitExceeded` with `LIMIT_KIND_DEADLINES` and `limit: 32` (`EFFECT_NOT_APPLIED`).
An edit's retry key identifies its durable outcome, including a refusal, and for a successful set or move it also identifies the generation of its future event.
Retry a refused set with a fresh key to attempt a new set after capacity becomes available.
The timer claims that generation before publishing a Due entry in the database's pool feed shard.
The event keeps its id across redelivery, and the database keeps its existing residency.
Each delivery carries a ticket from the pool's built-in root, for only the event's database and the client certificate, expiring in 30 seconds.
A pool move transfers the armed roles before adopting the destination head.

## Placed-node idle footprint

The local attachment catalog updates one name per attach or detach in a persistent ordered map.
Readers keep the membership version they captured, and versions share unchanged branches.
A placement allocates its writer queues and starts its worker when the first ordered write is submitted.
Head confirmation and Store read leases operate under the database lock until the worker is running.
Local writer progress schedules the database's next visit directly on the node's deadline queue.
A cold wake defers its job loop until its writer makes progress and has a published root.
Recovery with a fenced tail resumes job planning from its first available published root.
A node shares one bounded catalog page cache for the domain's open databases and job planning.
Opens of the same checkpoint share the decoded upper catalog image through that cache.
Reuse checks each source page through the store so the decoded image follows the same keyring leases as a fresh open.
An installed head brings table bodies into its read view on demand, even if they are already cached.
Each install opens sketch pages through storage so a cached checkpoint observes punctures.
Activation admission reads the node's in-flight count incrementally and paces keeper geneses and storage prefix reads.
The node's execution memory determines its default activation concurrency, keeper genesis and storage prefix rates, queue depth, and concurrent placed replays.
Use `--activations` or `--max-holdings` to override the corresponding concurrency limit.
Each node includes its busiest admission resource in its membership heartbeat.
Placement weights the bounded candidate window by the reported headroom, with saturated nodes available as fallbacks.
Ingress uses each connection's peer address to choose its candidate window across the pool.
The pool lineage KEK is coalesced in the key service, so activation no longer resolves a family to account for a KMS unwrap.

## Pool routing

Ingress ranks TLS targets by pool SNI using its published membership snapshots.
Each edge keeps one version per pool, and each node shares its pool's single version across routing, timer ownership, worker dispatch, zone peer discovery and the format gate.
The first three eligible nodes clockwise from the pool's ring position conditionally read the snapshot register.
The first refresher publishes by CAS, and any refresher can take over when publication is overdue.
Other nodes exchange snapshot tags with parents in a tree of up to sixteen direct followers per node.
Workers, ingress and control select gossip peers around the ring, and readers use member advertisements to discover addresses when recovering.
Peers transfer the full snapshot only when the reader's tag differs.
The membership ALPN on the peer listener authenticates the server and serves its pool's snapshot.
Database operations rank candidates in memory.
Redirects can resolve a writer through its exact member alias while a new version is being published.

Name and route keys use `name/<pool>/v2/<hh>/<name>` and `route/<cell>/v2/<hh>/<name>`, with the first SHA-256 byte of the name as `hh`.
A name page resumes in hashed-key order from the last name's exact key.
When S3 returns 403 to a register read, the register store checks for that exact key with a one-result listing under the reader's scoped grant.
An existing key or a denied listing leaves the read refused.
The cutover requires old rows to be rewritten with the new key and envelope before an existing cell starts serving under the new format.


A lifecycle request stays in the receiving node's pool and follows a writer redirect within that pool.
The node claims an unused route with `If-None-Match: *` and reuses an existing route only for the same pool and tier.
The pool's name register records a drop and any later in-pool rebind while the route retains its pool and tier.
Control updates the route in a pool move after the destination adopts the head and binds the name.
The operator role also owns route repair, deletion, tier changes and declared-loss updates to birth records.
Attaching a reserved fork creates `fork-attachment/<pool>/<db>` with its deployment name and tenant grants in its reservation pool.

Name squatting is an accepted residual risk.
A compromised node can claim unused names pointing to its own pool, and those claims are visible as route rows.
The bucket policy protects existing route and birth rows from pool-node replacements and deletes.

Each pool node expires the retry prefixes it ranks first for in its membership version.
If the bounded candidate window has no eligible node, the next eligible node clockwise in that version owns the prefix.
The runner expires ordinary receipts by conditional delete.
After a Store time witness establishes fork expiry, the runner advances the pool's fork retry watermark and deletes the receipt by tag.
These passes run independently of database traffic.

Fork keys carry a big-endian Unix millisecond issuance time and expire one retry window after issuance.
The serving version reads format 4 retry receipts.

## Paged lineage children

Each child's birth is immutable and is recorded before the parent's `lineage/<db>/children/<child>` entry is published.
Disposal appends a marker so an old birth retry cannot put a disposed child back in the live view.
A point lookup reads the one child's entry, and provider enumeration uses pages under one database's prefix.


## Store writer fences

Each root publication records the Store writer-history cutoff from the database's oldest retained root, fork pins and reader holds.
The fold hashes the retired prefix in position order, retaining the fence in force at the cutoff and all later transitions.
Recovery uses the cutoff in the publication to reproduce the same metadata and digest.


## Fork materialization

Compaction rewrites inherited current files even for a fork taken at the head.
The materialized fold closes its active parent edge and resets fork depth to zero.
The child rewrites inherited catalog pages under its own database ID and preserves the original birth evidence for retained cuts.
Filtered forks publish a child-owned catalog at birth and open at depth zero.
Their first log batch proves the original parent cut and selection from the immutable birth evidence.
Each birth record names the family's key directly.
Logkeeper's inherited inclusion-proof verifier still limits proof descent to eight fork boundaries in `history/src/proof/anchor.rs`.


## Custody placement IDs

New custody placement IDs are unsigned big-endian integers and must exceed the database's greatest admitted placement ID.
Reserving a placement advances that mark to the greater of its destination and link IDs.
Once the custody record is certified, the checkpoint needs only the greatest admitted ID for replay rejection.
An activation uses its exact reservation without advancing the counter.
Forks and restores preserve the counter when selecting earlier custody state.


## Birth-root retirement

A sharing fork records the parent root it opens in `lineage/<parent>/birth-roots/<child>` before its own birth root is written.
The parent collector holds the birth catalog until the final referring edge unlinks.
The periodic collection audit reads each database independently.
A node advances a cursor through the databases it writes, pacing one audit at a time over the configured interval.
Ordinary custody collection reads the database's own origin prefix for owed key destroys.
Disposal and loss release use that origin prefix before removing any revocation evidence.
The founder checks the remaining debt under the family prefix once its last child has unlinked and it can destroy the lineage key.


## Fork birth evidence

A sharing or filtered fork archives its first frame with the original singleton batch seal in its segment evidence pack before dropping the segment.
The history floor does not retire this pack while the database can admit another fork.
A disposed database keeps the pack through its remaining child edges and releases it after the last branch drops.


## Physical reachability through fork edges

A sharing edge records the catalog it inherited.
Collection checks the database’s own roots and follows an edge only when the referenced catalog can reach the object being collected.
The birth catalog’s index pages remain until its final referring edge leaves, even when the child already published a root.
A sketch page retires when its last current reader leaves.
An erasure opens roots in its issuer’s scope and follows sharing edges for candidate objects that may still have readers outside that scope.
A filtered fork starts with its own catalog and data files, and a declared-loss successor that inherits that projection records the projection’s owner.
