# R4 · Residence ledger, reader holds and deletion grants

The [reclamation boundary](../kernel/2-reclamation.md) and the [unified design](../kernel/README.md) specify the kernel rollout.
The kernel model gives each incarnation one conditional ledger, with session, hold, recovery and fork roots.
The writer that installed the current journal epoch grants an allocated name only when no live root reaches it.
Floor advancement governs logical read admission, and the recovery roots bound journal trim.
The Multi collector records upload tenures and walks the retained lineage roots and unrooted publications for one database before deleting objects.
The collector persists the seals it needs to retry puncture after an interrupted delete.
If a read loses a file before it returns any rows, the read can restart from the database's newest root. [Read restart policy](../../rust/crates/session/src/restart.rs)
Its gate still needs to show that settling a publication uses the exact root already walked and that a new reference cannot cross the final reachability check and provider deletion. [Multi collector](../../rust/crates/erasure/src/passes/collection.rs) · [Publication handoff](../rtdb/RTDB/Reclaim/Refines/Multi.lean)
The design below records the earlier residence-ledger approach.

## Goal

Replace every timer that today stands in for knowing who still reads a file with one linearizable record per database.
After R4, a file is deleted only when the ledger proves no admitted reader, recovery root or fork can need it.

## Approved design

The residence ledger orders eligible roots, admissions, retirement and deletion grants under one physical owner.
Multi uses the directory and lineage authority.
Classic uses a conditional-write head or a synchronized filesystem ledger in one lock domain.
The current authority and irreversible exclusions survive restore outside the data being restored.

The writer and replay installer publish complete immutable dependency manifests at each eligible cut.
Manifest edges bind the original basis and scope, including inherited layers, catalog and routing evidence, artefacts, replay coverage and the openable custody needed to use them.
A physical leaf names the owner, namespace, allocation incarnation, provider key and its immutable version or terminal creation identity.
A pack is one physical leaf. Each member that depends on it keeps its edge.
Keep explicit exhaustion so an incomplete or stale inventory supplies no negative evidence.

The authority orders claims from current publications, advertised historical scopes, holds, forks, in-flight work, recovery roots, and staging or transfer work.
Register the exact scope before storage I/O, and acquire additional coverage before expanding it.
The catalog floor governs admission to advertised history.
Closing issuance or renewal preserves already admitted work through drain.
An abandoned hold requires positive drain evidence or an enforced bound through the last possible provider access, including clock uncertainty.

The physical owner consumes the retirement receipt, checks zero reachability and closes new references in the same ordered decision that persists the grant.
The grant names one immutable publication.
Ambiguous writes retain their staging edges until reconciled or fenced.
An old authentic manifest cannot re-admit a granted publication.
Retries consume the same grant and settle only on exact removal, terminal replacement or conclusive absence.
The [Lean comparison](../rtdb/RTDB/Reclaim/ReaderRetention.lean) explains why an unrelated earlier hold supplies no deletion evidence and must not block eligibility.

## Invariants

- **GC-1.** Admitted reads, forks, recovery roots and operations retain their complete dependency scopes through their promised lifetimes and drain.
- **GC-2.** The physical owner's ordered grant binds the exact immutable publication, establishes absence of eligible dependencies, and excludes later references and late publication.
- **LIVE-2.** Fair collection and eventual provider settlement reclaim each retired publication after its final dependency and fence, including during unrelated holds.

## What R4 deletes

- `GarbageConfig::garbage_lifetime` and the system-time arithmetic in `TrieCollector::default_garbage_as_of` (`maintenance/src/gc.rs`).
- The fixed provider lease, tip-anchored read currency and the collector's first-observed wait give way to a dependency root that stays live through provider drain.
  During caller migration, the legacy strict cutoff has Storage regression coverage.
  The [serving lease law](../rtdb/RTDB/Serve/Lease.lean) covers the separate serving deadline.
  Storage switched to rooted I/O in `e73875ac94` and removed the per-object provider census in `8a13ae7715`.
  Owner cancellation stops new requests while an admitted provider task holds its exact permit through completion.
  The [handoff gate](../rtdb/evidence/W3-recovery-handoff-integrated-landed.md) separately checks a live provider losing its claim too early and a cancellation with a provider read still active.
- The unbounded in-process registry in `fold/src/partition.rs` (`Retention::readers`), or reduce it to a cache of ledger holds.
- Multi's reaper grace and wall-clock release stamps (`multi/src/store.rs` releases, `multi/src/main.rs` `--grace` check), once each release has deletion authority independent of its timestamp.

## State on main (2026-11-21)

- **Peer work, Multi side (extend it, do not duplicate it):**
  - `dd5a0b0fa` registers held catalog captures with the serving residence: [catalog reader holds](https://github.com/bijectionhq/rtdb/blob/dd5a0b0fa1b34c7691152762f41750856bcedaea/rust/crates/multi/src/catalog_readers.rs), the directory's `catalog_readers` map (`CatalogReader { owner, storage_root, replica_epoch, cut }` in `rust/crates/store/src/directory/mod.rs`), and Verus area [the catalog reader admission area](https://github.com/bijectionhq/rtdb/blob/dd5a0b0fa1b34c7691152762f41750856bcedaea/verification/verus/catalog_reader_admission/area.json).
  - The earlier residence model checks retirement and holds. [Historical source at `aa52621d3`](https://github.com/bijectionhq/rtdb/blob/aa52621d3dd39d8ddcd349dae262d31c9170071c/verification/tla/ResidenceRetirement.tla).
  - The earlier reader model compares retention policies alongside the Lean laws above. [Historical source at `b3adb3df5`](https://github.com/bijectionhq/rtdb/blob/b3adb3df5661141f5c4e7984992d836df100d027/verification/tla/ResidenceReaderRetention.tla).
- Under an authenticated retirement premise, the certificate proof preserves the exact identity and unrelated holds across arbitrary histories. [Certificate laws](../rtdb/RTDB/Reclaim/RetirementCertificate.lean)
  The [TLC renewal model](../tla/RenewedResidenceHold.tla) checks two observations of one ticket, a delayed renewal reply and bounded in-flight work.
  The [reclamation reader configuration](../tla/RTDBReclaim-reader.cfg) keeps the root through in-flight I/O, and its [early-release control](../tla/RTDBReclaim-release-during-io.cfg) exposes premature collection.
  The [serving lease rate proof](../rtdb/RTDB/Serve/Lease.lean) bounds stale service separately.
  The [Lean reclamation proof](../rtdb/RTDB/Reclaim/Minimality.lean) shows that a collector can guarantee safety and progress only with observations or environment assumptions that eliminate outstanding use at the chosen collection point.
  When a live operation and an abandoned operation can produce the same observations for any finite prefix, a safe timing-only decision cannot reclaim that object.
  Use a provider-use bound that covers the last possible dependency access, or a sound observation of drain for providers whose use has no such bound.
  The production ledger still needs renewable holds and a capability consumed by the reaper.
- **Classic side:** Native local-journal and local-storage nodes coordinate trie retirement through the filesystem ledger below.
  Bounded monotonic leases and the collector eligibility delay still cover the paths that use them.
- **Directory implementations:** `MemoryDirectory`, `DynamoDirectory`, `RemoteDirectory` exist; there is no object-store-backed one.

## Currency of the existing lease

The foreground query path and the maintenance task share the same pending observation and confirmed clock anchor.
They sample a monotonic clock before reading the published replica tip.
A sample replaces an outstanding sample only if it names a greater tip.
Installed progress confirms the pending tip only when it reaches that position.
Confirmation consumes the sample and retains the later of its clock reading and the previous anchor.

The bounded study modeled both observers with separate clock and tip reads.
It checked that the installed prefix covered the sampled publication frontier and that the clock anchor never moved backward.
It reached a confirmation while another observation was still in flight.
The controls covered reversing the clock and tip reads, confirming ahead of installation, moving the anchor backward and replacing a pending observation at an equal tip.
Lean proved coverage and monotonicity over arbitrary finite histories of recording, installing and confirming samples.
The former production proof checked the decisions under the surrounding mutex, including controls that weakened both an implementation and its contract.
The kernel's [fresh read law](../rtdb/RTDB/Read/Fresh.lean) uses a linearizable head observation to cover acknowledged writes.

The bounded study assumed an advancing published frontier and monotone installed prefix within one replica epoch.
The proof of the synchronous decisions relied on the caller supplying the clock sample and installed position from that same authority.
Query capture, delegated fragments and membership queries check the lease at admission, including paths that can answer from memory.
The native query fixture exercises the admission refusal and offline acceptance.
The legacy turnover fixture observes the successor retain trie files through its fresh lease interval and reclaim them at expiry.
The reclamation model checks that installing a successor keeps admitted I/O protected and that the successor can settle a predecessor grant. [RTDBReclaim turnover configuration](../tla/RTDBReclaim-turnover.cfg) · [Collector turnover checks](../rtdb/evidence/W3-collector-config-landed.md)
A native replay elects a successor on a shared journal while the predecessor holds an open cursor and observes the successor finish the installed retirement without another write.
The remote adapter fixture retains the catalog owner through cancellation until the provider finishes consuming the response body.
The hosted fixture passes an installed receipt through the directory floor, release queue and exact reaper and resumes after a lost provider reply.
The fixtures establish the local filesystem ledger and the hosted versioned release path with controlled providers.
A coordinated hold through hosted term placement and live-provider qualification remain open.

## Handoff notes

1. Start with the checked residence retirement configuration and the current Multi reader and reclamation call sites. [Residence retirement](../tla/RTDBReclaim-residence-retirement.cfg).
2. Define the ledger operations once, as a small trait both deployments implement (admit hold, renew, release, observe, advance floor), and implement it for Multi on the directory and for classic on conditional writes. Avoid making classic depend on the whole `Directory` trait.
3. Move physical retirement behind the grant owner, then remove each timer when the corresponding admission and recovery paths are covered.
4. Carry each catalog hold through the query context, the cursor's I/O region and served scan fragments.
5. Classic conditional writes: check each provider adapter (`storage/src/remote.rs`, local store) supports the primitive you choose; record any provider without it as unsupported rather than emulating it.

## Earlier admission and reclamation paths

These pre-kernel call paths record the earlier residence-ledger implementation and its refinement checklist.
Each physical effect needs a release decision tied to the authority that admits its dependencies.

| Path | Current boundary | Remaining obligation |
| --- | --- | --- |
| Cursor and distributed scan | Snapshot admission registers a Multi catalog hold through the backing store. Cursor and fragment polling retain their context for provider work. | Connect all attempts and cancellation paths to a renewable hold or confirmed drain, including classic stores and transaction and export entry points. [Snapshot helper](../../rust/crates/query/src/context.rs) · [Cursor](../../rust/crates/query/src/cursor.rs) · [Fragment](../../rust/crates/query-scan/src/fragment.rs) |
| Transaction resolver | Source and external transaction resolution acquire a catalog hold where the serving store supports one. The local ledger fixture checks that a query cursor over a transaction overlay can outlive the resolver and retain the hold until dropped. | Establish the cross-term contract on stores without a shared ledger and cover cancellation with in-flight provider dependencies. [Resolver](../../rust/crates/resolve/src/resolver.rs) |
| Trie compaction output | Hosted retirement plans carry observed provider versions for witnessed loose files. The collector records an installed removal receipt and advances the admission floor before queueing file releases. A successor can retry an incomplete handoff from the pending plan. | Couple the installed receipt, every dependency hold, the admission floor and the provider identity in one certificate. [Observer](../../rust/crates/observe/src/reclaim.rs) · [Intent and receipt](https://github.com/bijectionhq/rtdb/blob/520339532ec6ccd0acadddc722b4e937cad18758/rust/crates/maintenance/src/retirement_intent.rs) |
| Classic trie and block collection | Native local storage serializes reader ticket admission and the durable floor, and checks the installed receipt before physical trie deletion. Trie collection also uses the lease window and snapshot registry. The block collector uses an installed snapshot and configured retention. | Extend the classic ledger to qualified remote stores and the independent block and artefact collection paths. [Storage contract](../../rust/crates/unit-store/src/object_store.rs) · [Observers](../../rust/crates/observe/src/reclaim.rs) |
| Multi loose and packed objects | Hosted exact settlement handles witnessed loose trie files and fully released checkpoint metadata packs. The local path eraser runs under the volume maintenance witness and the directory lineage reservation. The simulator can exercise its missing-reference control only on a memory store. | Extend the contract to L0-bearing packs, old path-only releases and unversioned providers. [Reaper](https://github.com/bijectionhq/rtdb/blob/23cc4ae4a4f4bb3afffc5917e389ca3b23af5855/rust/crates/multi/src/store.rs) · [Fork references](https://github.com/bijectionhq/rtdb/blob/23cc4ae4a4f4bb3afffc5917e389ca3b23af5855/rust/crates/multi/src/reference.rs) |
| Derived artefacts and ordered pages | Stored artefact builds and their fallback builds hold their captured input catalog through provider drain. The derived lane retires uncovered records and unused builds. Hosted ordered pages have a separate directory-backed lifecycle and reaper. | Bind artefact retirement and repair to an exact publication, prove the last shared member is covered, and show how ordered-page scopes refine the residence ledger. [Derived lane](../../rust/crates/maintenance/src/derived_lane.rs) · [Ordered pages](https://github.com/bijectionhq/rtdb/blob/23cc4ae4a4f4bb3afffc5917e389ca3b23af5855/rust/crates/multi/src/ordered_index_storage.rs) |
| Captures, moves and installation disposal | The lifecycle paths use captured archive and installation identities, and the disposal code inventories provider objects. | Prove each lifecycle fence covers every affected reader, recovery and fork dependency, including provider work outstanding when the route changes. [Capture retirement](https://github.com/bijectionhq/rtdb/blob/23cc4ae4a4f4bb3afffc5917e389ca3b23af5855/rust/crates/multi/src/archive/retirement.rs) · [Installation disposal](https://github.com/bijectionhq/rtdb/blob/57fd618d5fd5eda05fe37364dcf54883e28348e3/rust/crates/multi/src/admin.rs) |

### Local trie release records

Readers and the trie collector open the ledger under one canonical storage root.
Admission and advancement hold the same exclusive filesystem lock.
Each reader retains a shared lock on its ticket for the lifetime of its snapshot and the provider operations that inherit it.
Closing the reader or exiting its process releases the lock.
The collector can unlink an abandoned ticket after taking its exclusive lock.
A live reader whose cut cannot cover the proposed floor leaves the retirement pending.

A successful advance synchronizes the journal-scoped floor before any file effects.
A release reads the exact installed receipt and checks that floor before deleting the batch.
A collector can reopen the storage root and finish a partially released batch from the same receipt.
The local contract assumes every participating node uses the same filesystem lock domain and storage root.
An offline journal replacement starts a newer epoch from the latest durable checkpoint.
The successor can admit that checkpoint before it has applied a known cut in its new journal.
Any opaque or earlier held catalog delays retirement under the new journal.
An installed successor floor closes new admission from earlier journals.
An exclusive compactor reset resumes admission at the installed cut of its newly adopted naming epoch.
Classic S3, Azure and GCS use one conditional-write head under the classic storage root for reader registration, release and floor advancement.
The head makes registration and floor advancement one decision and avoids deriving current admission from a possibly stale list of ticket objects.
Every successful update advances the sequence, including a cancellation that fences a registration with a lost reply.
The current classic grant owner checks the stored receipt and uses the conservative cutoff until the complete dependency census is wired.
A pending decision keeps the intent available for retry.
Multi queues scoped releases and the provider consumes the existing exact lineage grant.
A provider request retains its ticket through cancellation and releases it on drain.
A hosted checkpoint subscription renews through a new admission of the same cut and file claim at the current floor.
It only replaces its offer after successful admission.
Existing executions keep their independent registrations through provider and delivery drain, including after refused renewal.
An abandoned ticket without drain evidence remains in the ledger.
Independent maintenance and complete recovery-root retention still require custody and settlement integration.

A bounded serving catalog claim records live compacted primaries, artefacts recorded on each compacted trie, and the immutable files selected by its active search runs.
The versioned Classic S3 and hosted owners accept exact witnessed trie-owned artefacts from installed trie retirement receipts. A claim for a former catalog can omit an unrelated artefact and does not block its grant.
Hosted search retirement submits an installed retired run directly to the exact storage owner.
An opaque or oversized claim keeps the conservative scope. Search staging and uncoordinated readers still need their separate retirement paths.

### Generic fork admission

The source lineage reservation precedes checkpoint inventory reads and orders them against the collector.
A same-organisation fork resolves the selected root, its table blocks, and every replay member to the original physical object or enclosing pack.
It publishes those owner references with the provider identity of each S3 dependency and verifies that the recipient opens the same inventory before making the fork selectable.
A descendant reuses an inherited publication's original identity. Each read or materialization checks it under the source residence's authority.
The versioned deletion grant intersects these claims by publication identity.
A fork into a different organisation verifies and copies the selected inventory under the recipient's own storage key.
Historical block and timestamp admission require the precise dependencies to be present, independent of elapsed time.

### Hosted trie release records

The leader reads back the installed retirement receipt and registers its exact cut under the matching catalog admission floor.
The receipt names the logical file list by the digest of the selected plan.
Every queued release carries that residence, object namespace and installed cut.
The reaper consumes the release using a directory observation for the same storage root and journal that covers the certified cut.
A trie release from a legacy marker awaits a receipt in an enrolled residence.
[HostedTrieReclamation.tla](../tla/HostedTrieReclamation.tla) models the receipt, floor, release record, stale observations and a second residence with independent holds.
It treats file identity within one residence and completion of provider effects as premises.
The retirement plan already observes loose provider versions when available.
The hosted reaper settles witnessed loose files and covered checkpoint packs against their immutable S3 versions after validating current manifests and fencing inherited reads at the physical owner.
For older markers, it can recover the version from the authenticated receipt for the same installed cut and object.
Mixed-content packs, releases without a matching publication witness and provider qualification remain open.
The Bijection serving bucket denies versioning, so its physical retirement needs a separately qualified provider operation under the same directory authority.
[Hosted serving bucket contract](R5-recovery-roots.md#never-versioned-serving-buckets)

## Tests and proofs

- **Native:** a follower behind the log tip serves a held generation; the collector never deletes below a live hold; an abandoned hold expires after two sweeps and its generation becomes reclaimable (LIVE-2). Reuse the follower fixtures in [`node_faults.rs`](https://github.com/bijectionhq/rtdb/blob/be4116f4c52e3d238fdffd6d008e359549297dcb/rust/crates/conformance/tests/node_faults.rs) (`follower_cursor_during_collection`).
- **Verus:** the hold admission predicate and the floor computation.
- **TLA+:** the [takeover lease configuration](../tla/RTDBTakeover_lease.cfg) checks follower expiry, and its [age-only control](../tla/RTDBTakeover_control_age_only.cfg) exposes premature collection.
  The [reclamation authority configuration](../tla/RTDBReclaim-authority.cfg) covers the ledger version and epoch checks.
- **Mutations that must fail:** admitting a hold below `F`; expiring a hold after one sweep; computing `F` from an observation the CAS does not cover.

## Open questions

- The classic ledger layout (head object, chain, or per-follower holds).
- The values of `T`, `R` and the margin; the margin must still cover twice the clock-rate drift over `T` plus the longest provider request.

## Classic local compacted primaries

A coordinated Classic filesystem catalogs the compacted primary paths named
by each bounded reader claim. The installed retirement receipt closes old
catalog admission and checks those claims while retaining the local recovery
gate. A matching or opaque hold retains that primary. An admitted catalog
whose complete claim omits the file does not prevent settlement. Before the
grant can withdraw keys or unlink the file, it synchronizes a terminal
marker for its immutable name under the same filesystem lock used by file
creation. A later admission cannot claim a terminal primary at a new cut.

## Search staging drain

A coordinated Classic filesystem discloses a fresh writer attachment only
after synchronizing its locked witness. Admitted writes retain that
attachment through provider work. A collector can order abandonment only
after it acquires the exact witness exclusively or, for a directory-managed
upload, after the original epoch and region have drained. It does not infer
abandonment from the first time it observed an intent. Classic local
allocated search runs use the same catalog claim, recovery gate and terminal
name as primary-file retirement.

## Classic remote reader drain

A sealed Classic remote reader reserves a durable exclusive attachment
witness in the original key vault before registering the remote catalog
hold. Cancellation and provider work retain the registration as usual.
A successor with the same vault can discard an abandoned hold by opening
the exact witness inode and acquiring its lock. The catalog update compares
the ticket and witness identity before removing it. A missing or different
witness confers no authority. Unsealed providers continue to require normal
release until they have a shared drain authority.

Hosted maintenance does not use the raw-path grace sweep for inherited
manifests. A path-only marker leaves the declared source edge in place
until the held dependency can be withdrawn with exact custody evidence.
The local-volume maintenance path still has a grace fallback.
