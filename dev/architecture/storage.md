# Storage subsystem

[Embedded composition](embedded.md) specifies the target contract for typed decisions over one local keeper.

Spec: [storage.allium](../../spec/storage.allium) · Lean namespace: `RTDB.Storage` · Crates: `rtdb-blob`, `rtdb-format`, `rtdb-seal`, `rtdb-keys`, `rtdb-unit-store`, `rtdb-read-tiers`, `rtdb-scratch`, `rtdb-store`, `rtdb-store-fs`, `rtdb-s3`, `rtdb-aws-dr`.

## Installed host attachments

An [attachment](../../rust/crates/typed-memory/src/durable/decisions/attachment.rs) shares the local keeper barrier with typed writers and reserves a distinct installation domain.
It is an exclusive, passive writer for an independently addressed store whose owner supplies an opaque checkpoint and the ordered, already-decided effects after it.
A host can place its family image and metadata in one such record.
Two independent journals do not provide a joint commit.
Reopening checks the root ordinal and requires replay of the entire held suffix in order before admitting a write.
The writer holds the keeper answer guard through the lifetime of cached state, releasing it only for exclusive replay and publication.
A failed replay or failure to reacquire the guard stops the handle.
Discard the detached candidate if any record fails the host decoder.
A replacement covers exactly the current end and increments the generation without consuming a decision.
The selected objects must remain readable.
A missing or invalid held object stops recovery, and a partial staging write is never selected.
An uncertain append or replacement requires reopening.
The local keeper limits each stored object, including framing, to 256 MiB.

## Registered maintenance

The [maintenance driver](../../rust/crates/embedded/src/maintenance.rs) takes a single turn on the caller's task.
It tries a due rotation first. Otherwise a pending erase can ask retention to move and the driver checks once more.
A capacity failure remembers the sequence of the journal. Until that changes, a probe can collect but cannot repeat the same capture.
A stationary decision can change the sequence without moving the cut.
The registered writer reports whether the worker is still needed under the host's scheduling lock.
The host supplies the retention policy, clock, executor, cancellation and projection bytes.

## Scope and invariants

`rtdb-blob` defines the provider-neutral `BlobStore`, `BlobRetirement`, `ProviderProfile`, and disjoint `UnitSpace`/`ImmutableSpace`/`RegisterSpace`/`LeaseSpace`/`RetirementHandle` spaces.
A single `rtdb_blob::FamilySpace` selects the physical component below the storage root for provider opens and retirement.
The four components are `units`, `immutable`, `registers` and `leases`.
A retirement handle retains just the storage root beside its provider authority.
A register or lease prefix comparison checks the entire root in the same provider namespace.
One erasure call qualifies the relative key under that root and the selected family space.
The same constructor writes a mount or the entire deletion address into one buffer requested at the exact byte extent.
A record's family decides its custody (`rtdb_unit_store::unit_name::Custody`): durable records (Settlement facts) are written through a barrier, and records in ephemeral custody (read witnesses, Lease holdings) only through `EphemeralCustody` into `LeaseSpace`, without one.
The filesystem leaf mounts `LeaseSpace` over a handle that syncs neither the staged file nor its directories; object-store leaves mount it over themselves.
A recording read samples the durable witness generation before opening its masks.
The only write of answer bytes conditionally replaces a payload-free reservation after checking that generation and floor.
A retry observes the marker before validating, and never derives permission from the prior caller's outcome.
Erasing the marker revokes every outstanding send against its tag, even after cancellation.
A marker created too late to be listed cannot carry a pre-fence payload.
A unit publisher supplies the pager to `UnitStore`.
`rtdb-format::ipc::pages` cuts Arrow IPC files on their own block boundaries.
`rtdb-value::page_layout` supplies the fixed pager for opaque bytes and defines the layout consumed by the sealer of `rtdb-seal`.
`rtdb-seal` implements pure `Frames` and `Record` AEAD sealing with domain-separated `KeySource` and AAD `Binding`; `rtdb-keys` owns `KeyService`, dense per-database `DatabaseKeys`, publication `UnitKeyrings`, and protected-read tokens.
Sealed units carry a lineage, keyring and object locator followed by an RTDBF frame container.
A unit's keyring is the one that sealed it, for its whole life: an upload that finds its key already holding the same plaintext adopts the stored unit, names it on that original keyring through both key-home regions before returning (refusing once that keyring is retired), and withdraws it from its own publication keyring, which names only units it sealed.
Fork staging, restore staging and seal-archive packs adopt through the same `UnitStore::put_unit` path; a recovery-image replacement re-seals plaintext under its own keyrings.
The unit provides the frame's page and column keys and binds the locator and logical object name into chunk authentication.
The same frame codec seals and opens process-local scratch blocks.
A sealed scratch file is the only local file `UnitStore` takes a unit's plaintext from, so a process that dies during a flush, a merge or a derived build leaves no readable row on its disk.
`rtdb-unit-store` consumes `OpenedProvider`'s private `UnitSpace` to seal, publish immutably, verify digests on read (`read_object` and `observe_object`), and publish/settle due-armed fork-staged uploads.
Before a staged claim or birth the caller reads the attempt for the intended child.
An already closed attempt cannot start a claim on re-entry.
This check costs one register read per staged claim and is separate from the authorization CAS before payload transfer.
An in-flight claim can still outlive that read.
Both ordinary and prepared forks call `put_birth_root` with a staged store.
Its final `Passthrough::write` enters `UnitStore::put` for a root owned by this child.
The store uses the same durable intent, allocation, authorization, transfer and settlement as a sealed unit, even for an attempt that publishes only its birth.
The key family selects the existing immutable mount for this root and the units mount for sealed payloads on both send and recovery.
A suspended writer returning after cleanup must pass admission before transfer or already have a recorded handle whose future sends were accounted for.
An unfenced ambiguous transfer blocks physical clearance even if a retry finds a birth.
Other raw writes, including collection claims, family records and lineage edits, retain their own register protocols.
A complete physical inventory assumes those writers have quiesced or their work is separately covered.
Staging exhaustion alone cannot rule out a late register write.
The native leaf binds a `ForkReply` to the namespace, qualified key, operation and opaque allocation token, plus the content request on transfer and completion.
Decorators forward that reply unchanged.
The mounted `ForkSpace` opens it against the original request before issuing a transfer receipt or using Logkeeper's cancellation rules.
The leaf remains responsible for attributing provider metadata to the creating operation and verifying bytes under the observed tag.
S3, Azure and GCS rely on single-use operation identifiers, filesystem storage on the stage generation, and memory on its stored creator token.
A reply for another handle cannot supply a fence, a successful transfer or even a negative observation for this one.
`rtdb-read-tiers` owns the sealed-byte disk cache and peer read tiers with no keys or plaintext; `rtdb-scratch` owns always-sealed local spill storage.
`rtdb-unit-store` owns the shared `CacheBudget`, which also funds the process-local decoded pages, and these never enter the disk or peer tiers.
[`DecodedPage`](../../rust/crates/unit-store/src/decoded_page.rs) lists every form that the decoded cache keeps, and a reader asks for one of them by its type.
The decoded cache takes a `ScopedKey<PoolId, ObjectKey>` and `BufferPool` supplies its own `PoolId`, which only the budget makes, so a pool cannot name a page that another pool decoded.
A [pool observation](../../rust/crates/unit-store/src/cache.rs) attributes transfers, file routes, decoded page visits and event materialization to that view alone.
A visited page may already be decoded.
The [Changes reader](read.md#retained-history-work-for-changes) reports its history admission separately.
For a persisted ordered window, `PageReader` checks the pool, object and frame digests, ordinal, projection and opening lease before reusing a batch.
A hit can charge the row window from the verified batch length without reading the frame metadata again.
The reader still reserves the decode and builder bounds and applies the current cut and erase mask to the physical events.
For example, correcting a series observation creates a new version while an older page can still supply history at an earlier cut.
`UnitReader`, scan and whole-object reads acquire the opening lease after fetching ciphertext.
Stream comparison repeats acquisition for every transfer window.
Record openings use an uncached assignment so a suspended KeyHome response loses authority at its original deadline.
`Opening::current` checks each chunk and the return from authenticated decryption.
This bounds new openings under X-5 and X-7.
Plaintext already handed to a caller and key material in a suspended synchronous cryptographic operation remain subject to the process custody assumption X-6.

A patched view skips decoded retention because its base and patch may have independent keyring leases.
An erase replaces pages in place only in Arrow units, where each patch page holds exactly its original's plaintext length.
An erase of a cold Parquet file writes a new data file and new metadata under one keyring and swaps both in at once, so a Parquet file never has a page overlay.
Sealed cold Parquet data units stored under `rtdb-format::parquet::PARQUET_FILE` open through `BufferPool` and `PageReader::open_event_file` behind `rtdb-format::EventFile` with column projection pushdown.
The keyring slot owns revocation callbacks through weak references, so neither the cache nor outstanding scans extend the lease.
Invalidation fences pending fills across the shared budget and evicts every projection of the named object.
Readers already holding a batch keep their query reservation until they release it.
A `UnitStore` opened with a disk cache keeps the sealed pages a scan reads of its units, so a merge or range scan reads a large Arrow unit in windows through the cache rather than spilling a second copy.
A merge copies a large Parquet file or metadata object to scratch through `UnitStore::published_stream`, which hashes the stored bytes as it opens them and refuses them at the end if the digest is not the published one.
A dedicated blocking writer serializes region appends, whole-region second-chance eviction and durable tombstones.
The read tier serves memory-funded pending keeps directly and verifies only the CRC32 blocks a disk read covers.
A verified staged peer fill streams into the writer's active region with a bounded buffer.
Only `rtdb-blob` judges provider evidence for upload completion and cancellation, including whether the provider fenced a delayed transfer.
`rtdb-fork-staging` owns the staging obligation that survives logical closure until that evidence pays the exact outstanding upload.
It also settles a conditional delete against the observed tag and write identity.
`rtdb-store` owns conditional directory registers: a `RegisterStore` holds one provider `RegisterSpace` (create-only `create`, tag-CAS `replace`, tagged delete), opened from a leaf provider (`rtdb-store-fs`, `rtdb-s3`) wired only at Roots.
S3 data, register and key-bucket exchanges and KMS calls use the Smithy adapter in `rtdb-outbound`, with streaming bodies, the process's network port and pinned trust anchors for the exact granted HTTPS origins.
The adapter ends every attempt: a service has 10 s to answer after the upload, which counts at 1 MiB/s, a client can name another limit, and 120 s bound the whole exchange with its body.
The completion of a multipart upload has 60 s.
A write whose answer did not come in time has an unknown outcome, as one with a lost reply has, and a conditional write is sent once.
On S3 a conditional write is done only by a direct `200` with one entity tag, or a direct `200` or `204` for a deletion.
A reply with an `Age` or `Content-Range` header may describe another request, so it settles no write and proves no absence or unchanged object; a denial stays a denial.
A `304` confirms the version that was asked for only if it names no other one.
A write that found no credentials to sign it and a write to a bucket that does not exist are definite failures; a credentials provider that timed out leaves the outcome unknown.
The checked-in cell IAM template grants Control `ListBucket` at the `head/` census prefix and `GetObject` under that physical Logkeeper namespace.
RTDB supplies Logkeeper's register and object ports and constructs the key home's regional AWS clients over that same adapter before handing them to `keyhome::AwsKms` for segment keys.
Each recovery-region S3 or KMS origin needs its own entry in the grant.
Deploy binds the process's AWS composition once (`providers::Bound`); every S3 bucket and KMS client is scoped to its own bucket or service origins in the region its key ARN or the process names, and all of them share the one explicit credential provider.
A read of a lineage pool KEK can use the recovery bucket when the primary reports `Busy`.
Creating a lineage pool KEK requires the primary, and a definite primary refusal propagates to the caller.

### Closed units in the erase ledger

R97 unit ids start with the minter's eight-byte R57 cell number in big-endian order.
Submit and Stage refuse a shorter unit id before ordering, including when a counter creation or alternative arm supplies it.
The SHA-256 closure digest identifies the entire unit, including its suffix.
The unit key carries the closure digest alongside its logical cell.
For a held copy those keys come from the stored hold, held-unit and exact-generation attachments, while the markers follow the copy's source cell.


The shared erase reader retains the admitted entry positions alongside each merged lineage mask.
An inherited text correction planner can open only the ledger entries after the previously reflected prefix through its captured upper entry.
The positions distinguish whole-subject marks and version-exact marks without interpreting the merged mask as a new erase.

An erase ledger entry (`rtdb_erase_ledger::erase_ledger::Entry`) names, beside the subjects and versions it masks, the units an erase by unit closed, each only by its domain-separated SHA-256 digest (`Entry.units`, the 32 bytes of `rtdb_value::key_id::KeyId`), so the store keeps no plaintext unit.
The root's entries are the fork family's one record of the closure: every family member's `ErasureReader` reads its chain's ledgers into `LineageErasures`, whose closed digests refuse a later write of the unit (spec/erasure.allium, `ErasedUnitsStayClosed`).
The entry is written and the masking mark raised past it before the erase is acknowledged, and a family member reads the chain's marks afresh before it decides a write.
Every member admits reads under the committed family mask through `admit_replica_read` and `FamilyClosure`, including before any local resolution (R52).
`LineageErasures` records the originating erases from the chain and the local resolutions recorded by the member's own ledger.
An issuer whose erase closed the units and left rows to later entries (`Entry.rows_owed`, `Entry.part_of`) owes such a resolution itself ([Erasure](erasure.md#an-erase-of-more-rows-than-one-record-names)).
The writer applies local resolution before freezing a flush cut, including on park and on recovery of an open cut (R56 K12).
Before admitting the uploaded files, it checks the closure again and re-uploads under the new mask if a resolution tainted a table during the upload.

A resolving entry names the original erase (`Entry.resolves`, the issuer and its position) beside the versions reached and the unit digests (spec/erasure.allium, `MemberResolvesFamilyEraseInOrder`).
`erase_ledger::family_resolutions` locates each live member's resolving entry.
Hosted erase status reads the live masking mark before it opens the issuer's entry and before it counts any member's resolution.
The root's erase status reports `ErasePending.family_masked` from the issuer's committed ledger entry.
The current hosted receipt reports `Purged` once each live member's erase job covered its resolution and settled its punctures (`FamilyEraseCompletesInTwoPhases`).
The storage planner and independent audit open the registered roots and retained fork-edge pins.
They follow each immutable reference under the catalog's successor scope.
The outside-reach pass reads those catalogs to protect original objects still shared with a database outside the erase scope.
Retained catalog references cover objects, while retired-log coverage comes from the witnessed disposal receipt.
The hosted family receipt includes every settled member job's physical work, audited objects and keyrings.
It counts each log once, after all of that log's puncture obligations are accounted for.
The family settlement time is the latest witnessed settlement when every member supplied one.

## The keystore port

`rtdb_keys::keystore::Keystore` is all that RTDB asks of whoever holds a storage domain's wrapping key.
It reports the posture of that key, wraps one 32-byte key and unwraps it again.
The wrapping key never enters RTDB, and the port has no call that creates, rotates or destroys it.

| Implementation | Where its key is | Who opens it |
|---|---|---|
| `rtdb_aws_dr::key_bucket::KmsKeystore` | A multi-Region KMS key | A cloud deployment |
| `rtdb_keys::bucket::FileKeystore` | A local key file | A local deployment |
| `rtdb_keys::bucket::MemoryKeystore` | Memory | Tests and memory media |

The context of a call is associated data, so a wrapped key opens only under the context that it was wrapped under.
It holds the storage domain, the space and the generation.
It names no tenant, no parent key and no record of how the host came by its key.
`unwrap` answers with a whole key or a typed `KeyFailure`: bytes that open to anything but 32 bytes are `InvalidEnvelope`, and every other failure is `Unavailable`.

A keystore sees only the master keys of generations through this port.
`BucketKeyService` makes a master, has the serving region's keystore wrap it, keeps the same wrapped bytes in both key buckets and destroys them there.
The keystore of either region's `Medium` opens those bytes.
It wraps the data keys itself under that master, so `KeyService` is RTDB's own ledger of generations and not a port of the host's custody.
Lineage keys take another way to KMS, through Logkeeper's `keyhome::Kms`.

The `wrap` and `unwrap` callbacks of the C ABI (`rtdb-ffi` `keystore.rs`) have the same shape: a key id, a context and one 32-byte directory key.
They are a separate bridge and do not implement this trait, because `rtdb-ffi` opens an embedded directory and no storage domain.

The family-head protocol is no part of the port.
It moves the state of a fork family between regions, it uses `KeyService` and the lineage keys as any other caller does, and generation wrapping depends on nothing in `family_head`.

## Object names and mounted spaces

The [path grammar](../../rust/crates/value/src/object/path.rs) checks both whole object names and single directory entries, and the store's [object key](../../rust/crates/blob/src/key/path.rs) is a text that passed it.
Whoever holds only a signed name, as a recovery certificate does, judges it by the same grammar without the store.
The grammar admits nonempty components separated by a single slash.
Leading dots, backslashes, colons, empty components and zero bytes are excluded.
The first component `keys` belongs to the key home.
A valid deeper component called `keys` must be checked again when removing a provider prefix would expose it as the first component.
Joining valid names keeps the first component intact and checks the combined extent before appending.
Stripping a directory starts after a whole slash code point, even when either side contains multibyte characters.
The [family selector](../../rust/crates/unit-store/src/unit_name/family.rs) classifies whole components.
Every `catalog/` entry is a sealed unit that requires closure, travels to recovery and uses durable custody.
Every `collection/` entry is a durable register outside that closure and transfer protocol.
Only a unit is eligible for cache and peer reads.
The [permanent directories](../../rust/crates/unit-store/src/retirement/permanent.rs) separate object admissions from witness floors.
The raw mutation guard and listing projection check a complete component at each directory boundary.
One family decision routes ordinary creation, publication, replacement, deletion and retirement.
Only a physical unit or root descriptor can open a permanent admission.
Admission, claim preflight and retirement probes refuse virtual page views, unknown families and families outside closure before writing any register.
Root resumption and explicit retirement share a single payment decision over the sampled state and tag.
Only a closed row selects erasure and it carries that row's original target and tag.
When an earlier payment landed without a reply, explicit retirement verifies absence and a resumption scan skips the settled row.
The admission inventory uses the same family test to recover the logical name.
A root creation still reserves one send before the immutable write, including the staged fork path.
Only the dedicated admission and witness transitions write the protected directories.
At a fixed register mount, qualification and stripping recover the same catalog page name and therefore the same issued number.
The [flat listing adapter](../../rust/crates/blob/src/key.rs) appends the final slash after qualification, with an explicit size check.
A present name that lies outside that byte prefix is skipped.
An in-range row must start with the entire configured provider base when one exists.
Missing names, wrong bases and malformed public keys leave inventory coverage unknown.
The [continuation guard](../../rust/crates/blob/src/object/listing.rs) remembers each nonempty token for one complete traversal.
The first repetition fails even if separated by other successful pages.
An explicitly empty token fails as well.
Only a reply with no continuation ends the traversal.
The provider still has to list the entire requested range.

## Home and serving accounts

The cell home account owns one domain's registers, data objects, key buckets and KMS keys.
Logkeeper has media of its own beside RTDB's (`deployment.cloud.log`): a registers bucket for its heads, hints and pool directories, and a key home of two buckets under a multi-Region KMS key for segment keys and the pool KEKs that wrap them.
A keeper writes only in Logkeeper's registers bucket. In RTDB's it reads the domain bindings of the pools and nothing else.
Workers and the control process hold no right on the log's key home.
Logkeeper's registers bucket is encrypted under S3's own key, so a keeper needs no right on any KMS key, and it refuses every put without a precondition.
What RTDB keeps beside a head, under `registers/rtdb/keepers/`, lies in RTDB's registers bucket under RTDB's KMS key, in every deployment.
The [cell](../../rust/crates/cell/src/head_objects.rs) routes each object of the log tier by its key: `registers/` goes to the cell's registers, and `head/` and every other key to Logkeeper's.
The tombstone of an unborn database is the one RTDB object at a head key, so it lies in Logkeeper's bucket. It has to race the birth on the same slot.
`RegisterSpace` supplies the qualified provider prefix and `RegisterFamily` derives its scope from its grant class.
`RegisterNamespace` supplies the literal parts around that scope to the local key builder and the managed deployment policy compiler.
Managed AWS IAM uses the bucket-root register mount.
A nonempty storage root qualifies only the register mount and requires separate managed grant approval.
Processes in cell accounts use those same resources under pool-role grants constrained by the cell's Organizations OU and the account's own pool namespace.
The Organizations OU is the account-set condition on direct storage access, so retiring an account removes it from the cell OU after its pools drain and the issuer closes certificate admission.
The issuer's home register grant point-reads only the cell account and PoolDomain families and holds no list grant, so a denied read is a definite storage denial, never absence.
The register bucket denies its deletion and reserves conditional writes to the home control role.
Member nodes, workers and followers retain their distinct write and delete permissions.
The authoritative home resources keep their existing posture and conditional-write checks, including on the recovery copy.

## Recovery region

A cell has one recovery region, a second AWS region beside its serving region.
Control chooses it when it creates the cell, from the cell's residency terms and a partner table keyed by region and residency regime, and refuses a cell with no partner in its regime (round 28 G1).
The choice never changes for the cell's life: moving it means a new cell and moves into it, because a key bucket cannot be replicated after the fact.
RTDB does not choose it and keeps no table of it: the cell module takes it as `recovery_region`, with an `aws.replica` provider configured for that region, and the cell passes nothing else for it.

### What is replicated, and by whom

Every key object the domain holds (publication keyrings, lineage keys and their KEKs, Logkeeper segment keys, token-key and due-signing generations) has a copy in the primary key bucket, in the serving region, and one in the replica key bucket, in the recovery region.
Segment keys and their KEKs lie in the log's key home, under the log's own multi-Region KMS key, and every other key in RTDB's, under the domain key.
The module creates the replicas of these two keys in the recovery region and replicates no other key.
Each key home has its own pair of buckets and its own multi-Region KMS key, whose replica the module creates in the recovery region. A deployment that names one KMS key for both is refused.
Only nodes and followers open the log's key home. A worker holds no right on it, and neither does a keeper.
KeyHome live envelopes use RKH4 with a revision, a random write identity and the payload.
KeyHome does not read the payload.
The inclusive generation floor of the swaps of an erase is a field of the keyring payload, whose format is RTDB's own.
This changes every live KeyHome key, including segment and wrapping keys.
Start with a fresh key domain.
RKX1 retirement is terminal.
RTDB writes and destroys both copies itself: keyhome writes the primary first and then follows the secondary, and `BucketKeyService` writes and tombstones both buckets.
A keyhome operation succeeds only once the secondary holds the primary's revision of what it changed, or found already changed, so a retried puncture or retirement finishes a follow an earlier attempt left undone; RTDB writes no keyring into either bucket directly (`PoolLineageKms` writes the pool KEKs it wraps lineage keys under into both buckets itself).
So a healthy cell stops writing soon after its recovery region is out of reach.
No new key is confirmed then, and a writer needs one after 4,096 log records of a database, for each new segment (at its start and after 24 hours) and for each flush.
Records under the keys it already has go on, and so do reads on running nodes.
A node that restarts does not start until the recovery region answers, because opening the key home asks both buckets how they are set up.
`rtdb_key_home_secondary_silent_seconds` shows it, and `RtdbKeyHomeSecondarySilent` pages.
[second-region-outage-proposal.md](second-region-outage-proposal.md) compares other choices.
Each pool has numbered generations of the KEK that wraps its log segments' data keys: the first at `kek/<pool>` and later ones at `kek/<pool>/g<generation>`.
A node seals under the newest one, and an operator creates the next with `rotate_pool_kek` ([control plane](control-plane.md)).
A node that cached the old generation seals under it for up to `L_KEY` (30 s) more.
A rotation protects only segments whose keys are created after it.
No older segment key is wrapped again and no older KEK is retired, so whoever holds an old KEK and reads the key bucket still opens the older segments.
The lineage KEK of a pool (`lineage-kek/<cell>/<pool>`) has no generations and no rotation.
So a rotation alone is not a full answer to a compromised key: wrapping old segment keys again, retiring old KEKs and generations for the lineage KEK are an open design.
`rtdb-keys` owns the publication keyrings and lineage secrets on the shared Logkeeper bucket port.
The deployment admits that port only for two distinct, never-versioned key buckets.
`Keyrings::settle` (through `UnitKeyrings::settle`) reads the primary, follows its revision into the secondary, and answers live or retired only once the secondary holds it; RTDB asks it wherever an answer depends on the recovery region's copy.
`PublicationKeyHome` answers reads in two ways.
`Keyrings::read` serves readers and may answer from the secondary while the primary is unreachable.
`UnitKeyrings::primary_keyring` reads the primary bucket alone and returns a `PrimaryKeyring`, the only value the erase job, its audit and the collection walk take successors from.
During a primary outage those passes refuse `rtdb.storage/key-home-busy`, delete nothing and stay owed to their timers.
An absence at the secondary is confirmed at the primary before it is reported as a missing keyring.
Both key buckets are unversioned, and their policies deny versioning, Object Lock and replication, so a tombstone or a puncture leaves no readable copy behind it.
The deployment decides which key service a process may open, and no setting waives it.
A cloud deployment opens `BucketKeyService::open`, which reads the posture of both buckets and both keystores before it makes any key, and refuses `rtdb.crypt/key-media-drift` on a bucket that keeps versions, replicates, locks objects or shares the other's region, and on keys that are not enabled replicas of one multi-Region key.
The posture is read at open only; the bucket policies keep it from changing afterwards.
Nobody is denied `s3:PutBucketPolicy` or `s3:DeleteBucketPolicy` on a key bucket, and either right can remove those denials.
Premise X-9 therefore covers every principal that holds one of them, not only the role that applies the module.
A local deployment opens `BucketKeyService::files` on one disk, and its processes listen on loopback only.
Its keys last as long as that disk, and the disk may keep a readable copy of a destroyed key, so premise X-9 does not hold there and an erasure settled in a local cell is no evidence of physical erasure.

**Premise: only RTDB's own server roles write the key buckets, each on its own paths.**
An erase mark and a retired key hold only while nobody else replaces or deletes the object that carries them.
The owner approved on 2026-12-22 that everyone except RTDB's own servers is refused.
A pool's node writes both key homes, a pool's worker writes keyrings alone, and the control process creates due signing keys alone.
The key bucket policies enforce it (`rtdb-cell` `storage.tf`, `key_write_boundary`): they refuse every put from another role or on another role's paths, every put without a precondition, every delete or rewrite from anyone, and every lifecycle configuration, since an expiry rule deletes keys.
A node that somebody takes over can still write what a node may write. That is the accepted limit.
The role that applies the module can remove the policies, so the premise also covers that role.

No caller's KMS root is replicated.
A Bijection assignment, receipt or archive key stays in its own region: verifying durable evidence needs only public keys, which the caller's ledger keeps, and grant chains live five minutes at most.

### Recovery history storage

The cell provisions a dedicated unversioned history bucket in the recovery region, encrypted with the cell domain key's replica.
The bucket policy admits ordinary data access for the cell's node roles, including member nodes that meet the organization, OU and pool-tag predicates.
A cell with commissioned recovery partners owns one dedicated declared-loss reader, `role/rtdb-loss/<cell>` (`rtdb-cell` `recovery_reader.tf`).
Only each partner's designated recovery node role may assume it, from the partner's own account, carrying that pool's `rtdb_pool` tag and an `rtdb-loss-<operation>` session name.
Its own grants are reads and listings of the history bucket and `kms:Decrypt` through S3 for that bucket; the bucket denies it every other operation at all times.
Nothing static binds an operation to that reader: each session the partner's designated node opens carries a session policy that narrows it to the admitted loss's covered prefix and reader expiry, which the node reads from the admission in the witness, so no deployment input follows an operation and a renewed reader expiry needs no infrastructure change.
The prefix listing exists only to settle absence: S3 answers a `GetObject` for a missing key with 403 unless the caller may list the whole bucket, so a denied read is settled by one strongly consistent listing of exactly that key, and only S3's `NoSuchKey` or a listing without the key reads as definitively missing (`rtdb.deploy/recovery-object-missing`); any other failure is unavailable.
Its identity grant permits it to decrypt under the replica domain key only through S3 for this bucket.
The key and history buckets deny enabling versioning and Object Lock.
Every storage bucket denies S3 replication because a permanent version delete would leave the replica readable.

RTDB ships fenced Logkeeper segments and registered catalog checkpoints to this bucket.
An erase that uses physical deletion must include all history copies before issuing a purge receipt.
A puncture must settle in both key homes before the replica can count as erased.
On the publishing side, the erase ledger enumerates the entry, table pages and scoped publisher pages of a closure.
The unit store ships their sealed bytes before publishing their keyring names, and the ledger advances the masking mark only after that publication succeeds.
Deletion of a shipped immutable object waits for its recovery name to be replaced with a byte-empty tombstone.
The tombstone holds the name for good, so an in-flight create cannot reintroduce the sealed bytes.
A seated writer ships the ciphertext of fenced predecessor segments through its authenticated keeper port.
It checks the complete ciphertext chain against the installed successor’s quorum fence, copies the chunks under their original keys and publishes the manifest after the last chunk settles.
A shipment that fails is tried again after 2 s, and then after twice the last pause, up to 5 min. At that pause each failure counts `rtdb_recovery_ship_stalled_total`. The pauses are in memory, so a new writer starts again at once.
The admitted drop journal settles the replica manifest and chunks before recording a completed drop.
Collection copies the catalog and its reachable immutable objects before it ships the registered checkpoint.
Each copied unit retains its original sealed bytes.
The visitor passes each object with what its parent records of it (`rtdb_unit_store::recovery_point::Recorded`), and `UnitStore::ship_recovery_object` holds the bytes to that before it sends them.
The root object goes last, so a recovery point whose root is there is complete.
A pass therefore starts from the newest root that is there whole (`held_by_last_point`) and sends only what that root's own pages do not name.
Where an object is damaged, gone or has another copy, the pass ships the rest, sends no root and refuses `rtdb.erasure/recovery-point-incomplete`, whose context names what is missing.
It then collects nothing, so the last complete point keeps what it names while an operator repairs the object.
An erase waits for that too, also past its deadline. The objects that wait can be the last readable copy of the rows in the damaged one, and a legal hold can cover those rows. RTDB does not know the holds, so nothing goes while nobody knows.
From the margin of the deadline on, `rtdb_erasure_images_held_late_total` pages. The way out is to repair the damaged object, first from the files that a merge read to write it, which are still there because nothing went. The next pass then completes a point and the erase goes on.

**What would let an erase go before the repair.** A recorded decision of the custodian of the holds for this database, which names the position up to which it read the holds. No stored form carries it yet, so `released_by_custody` answers no and the rest of this paragraph does not happen today. The record of a declared loss (`LossHolds`) cannot carry it: it is decided once, for a log that has ended, and a living database can get a hold afterwards.
With the decision, and inside the margin, the pass takes what falls under the erase (`let_late_erases_go`): what a root before the oldest kept one named, and ended uploads that no root names.
Where the last complete point needs one of these objects, the pass first withdraws it: it replaces the copy of each older root object with a tombstone, the last complete point last. Only then do objects go.
The tombstone is the one record of that step, so a pass that follows a crash finds no complete point and goes on.
Where the last complete point needs none of them, it stays.
An outage of the recovery region is no damage. The pass fails there before it takes anything, and the receipt of the erase needs both regions in any case.
An object whose header is damaged too hides which objects replaced it. Then nothing is taken, and the erase raises its own incident.
While no complete point stands, each pass raises `rtdb_erasure_recovery_point_lost_total`.

**The points of the relatives.** A fork shares files with its parent, and a pass over either can take a file that no current root of the family names. The last complete point of the other can still name it: its newer root is published, and the point of that root is not complete yet, because its own pass has not run or because an object is damaged.
So before an object goes, the pass asks the points of each member that its search for a reader visited (`Reclamation::outlives_points`). An object that one of them names stays, with its record or claim. It goes with the first pass after that member completed a newer point.
An erase that waits for the pass waits for that newer point, also past its deadline. Only with the decision of the custodian about the relative, and inside the margin, are the relative's older points withdrawn first and the object goes after them. The incident names the relative.
The pass reads the claims of a member once (`recovery_claims`), and again only when the reading behind a decision shows a newer root of it. What a claimed root names is read once too, because a root has the digest of its content in its name (`RootNames`).
For a family of 50 that is about 400 requests and one walk of each claimed catalog in a pass, whether it deletes ten objects or ten thousand.

**Why the two sides cannot miss each other.** A sender announces its root object, then reads that its root is still the newest, and only then sends. A pass that deletes reads the root register first and the announcements after it.
So a point that the answer lacks is of a root that was the newest at that time or later. The decision to delete read the same newest root, so it saw what that root names. A root published later can name an object that nobody reads only after a claim on it, and then the name of the object does not close.
`RTDB.Reclaim.PointAnnouncement` proves this for a sender and a pass that stop after any step. It rests on two registers and one listing:

| What | Written | Read |
|---|---|---|
| The root register of the database (`CollectionKey::RootRegister`) | by its writer, with a compare-and-set | by both sides with `read_root_register`. It is one tagged `GET` to the provider, and no copy answers it |
| The announcement, which is the `Bucket` target in the permanent admission of the root object's name | by the sender with `announce_recovery_point`, a compare-and-set that has succeeded before the sender goes on | by the pass with one tagged `GET` for each admission |
| Which admissions exist | before the root object is stored, so before its root is published | by the pass with `unsettled_names`, a listing that starts after its read of the register |

Both rest on the premise X-24 of `spec/rtdb.allium`: a read or a listing that begins after a write was acknowledged observes it.
A write whose answer is lost never counts as done. Where the announcement is unclear, the sender stops and sends nothing, and an announcement that lands late only adds a claim. Where the shipment is unclear, it was announced before, so it is counted already. Where the withdrawal of a copy is unclear, the pass reads until it sees the tombstone or fails, and no object goes in between.

**What ends an announcement.** An announced root counts like a complete one until one of two things ends it: that database has a newer complete point, or its copy is withdrawn. The tombstone then refuses a shipment that arrives late. Nobody takes back the announcement itself.

| What happened to the sender | What ends its claim |
|---|---|
| It stopped, and its root is still the newest | Nothing has to. The newest root is a reader, so the announcement keeps nothing more. The next pass of that database announces and sends again |
| It stopped, and the root was replaced | The next complete point of that database. An erase that waits for the pass withdraws it inside its margin only once the custodian of the holds let it go |
| The database publishes no root any more | The same as in the first row: its newest root stays a reader |
| The database is suspended. Its passes then ship nothing | The first complete point after the resume, or the withdrawal by an erase that the custodian of the holds let go |
| The database was dropped | Its final retirement: from then on its points claim nothing. Before that, the withdrawal by an erase that the custodian of the holds let go |
| The announced root does not open, so it could name any object | The same as for one that opens. The withdrawal takes it by its name and does not read it |
| Its root object was retired | Its admission is closed then and claims nothing |

The withdrawal needs neither the writer nor the keepers of that database. It needs the recovery region, and without that the erase has no receipt anyway.
So an erase waits for a dead announcement until its margin at the longest. Without an erase, the shared objects that only this root names stay until that database has a complete point. This costs storage, and no limit of time ends it.

**During an upgrade.** A build from before the announcement reads the register first and announces with the shipment, and it does not ask for the announcements of others. So the two sides can miss each other while a node of either kind runs.
A pass can then delete an object of a point that arrives later. The point says that it is complete and is not. Nothing refuses this order, and no read of the serving region is affected. Only a recovery from that point after the loss of the serving region would miss the object.
Upgrade all nodes of a cell that run passes before the serving region may be given up. After the last one, each database with a fork or a parent has to complete one more point: its next flush publishes a root, and the pass after it ships it. No node goes back to an older build after that.

A new point becomes complete once the bytes are put back, or once the newest root no longer names the object: its table is dropped, or retention removes the whole file. A merge or a rewrite cannot leave the object out, because it has to read it.
A process remembers up to 65,536 copies that it saw arrive, so the passes over an incomplete point do not send the whole database each time. After a restart they do once.

**A finer rule, not built.** The pass above treats a damaged object as if every superseded object could matter to it. A rule for each object would keep only what helps to repair that one: the files that a merge read to write it. Such a file still holds the rows, so the damaged one could be written again from it, and everything else could go at once. This needs a recorded link from each merged file to its inputs, which no stored form has today: a retirement record names what one root left, and not which file took its rows. An erase would not win over the link by itself: an input that a legal hold can cover stays until the custodian of the holds decided.

**A point that names its loss, not built.** Where the damaged object holds rows that nobody can read any more, a point with a list of what it misses is better than none. It would also make the withdrawal needless, since the newest root could be shipped at once. It is a new stored form that each reader of a point has to understand, so it needs a decision first.

**What each pass sends again.** The names that an erase puts in place of others are in no page of the root, so the last complete point does not cover them. A pass of a process that has not seen them arrive reads each once and sends it once. That is at most the live patches and replacement files of the erases since each file was last merged: for one file no more than one patch for each erase that reached it. A merge ends it for its inputs.

**A scrub, not built.** The passes check an object once, when they send it. Nothing reads it again until a query, a merge or an erase needs it, so damage that comes later is found late, in either region.
[How stored objects are read again to find damage](object-scrub-proposal.md) says who would compare each object with its record, how often and at what cost.
A unit filter that leaves out a unit its file holds is another fault. An erase asks the filter first and would skip such a file, and its receipt would be false. The audit of the erase asks the same filter, so it does not find this. A merge compares the filter of each input with its rows (`rtdb.maintenance/units-missed`), and an erase compares it with the pages that it patches, but a file at the last level that nothing overlaps is never an input again, and the archived runs that a merge writes are not compared after they are written.
The writer of a file would have to make that comparison before it publishes, which is not built either.
A segment drop retires the segment's copy at once, and the root that covers it is shipped by a later pass. No recovery sees that gap.
A replacement reads the certified image, which keeps its own copies under the certificate's prefix, and never the segment copies or the shipped checkpoints.
Today no code reads those two after a loss: only an erase ledger entry is restored from this history, in the serving region.
The drop has destroyed the segment's key in both regions before, so the order of the two steps does not matter to the copy either.
Hosted purge receipts include a Replica line once the regional key and deletion evidence settles.

The checkpoint and fenced-segment manifests authenticate their own contents.
Each region's copy of a recovery object is sealed under that region's own bucket generation: the certificate binds two regional generations per bucket, and the source re-seals the same plaintext for each region instead of copying one region's ciphertext, so destroying one region's generation erases that region's copy alone.
The signed inventory therefore names each object's plaintext digest and length, which each region's read-back must open to under its own generation.
The E2 coverage journal commits a Cell manifest after both regions' seals of the v2 database certificates and their inventoried objects read back and open to the exact signed bytes.
The first region in the signed pair fixes the signed certificate by create-only publication under its own generation.
A retry authenticates that durable winner against the same certificate body, seals its exact signed bytes under the partner region's generation and reads them back there before reporting coverage.
The Cell manifest records the digest of the signed certificate, which both regional seals open to.
A witness barrier selects the complete database census and a dependency-closed vector of cuts.
The Cell manifest binds that barrier, the region pair and a common grant prefix with one certificate locator and digest per database.
The manifest link and its successor chain reach a fresh key-home issuer mark.
An image claims no issuer mark, since its export reads the files under no erase, so admission replays every issuer's closures from its first.
`import_image` writes the replacement's files under all of them, and the birth root owes each.
The independent view supplies the current generation journal, restorable floors and witnessed time.
A missing or destroyed generation or an expired bucket refuses the entire manifest.

The serving and scope-confirmation replies can carry a database's covered position, Cell manifest digest and database certificate digest from that verified publication.
A reply without validated coverage leaves the outbound fence closed.
Ordinary commits can advance during replication lag, while effects with causes above the certified position await coverage.

### Erasure across regions

Each segment has one [retirement row](reclamation.md#pending-segment-attempts) binding sender authority and settlement to its fenced extent.
Format 5 stores the predecessor as Logkeeper’s unsigned 128-bit identity.
A sole sender and its withdrawal carry a 128-bit generation computed by the journal decision.
A row can name a beginning, identify a predecessor, or leave ancestry unknown.
Only an exact range match can strengthen that evidence.
A retry that loses a race to withdrawal, terminal work or disposal cannot recreate authority from an earlier read.
The [segment journal](../../rust/crates/reclaim-ledger/src/collection.rs) reports the first physical location whose key retirement remains unproved.
The index rejects duplicate identities and competing links, including competing beginnings.
It maps each observed parent to a journal position and the walk checks the observed header before following a link.
A live drop requires settlement of the linked predecessor prefix, even when several empty segments share a position.
A whole-log journal decision uses one walk to bind the final segment to both its identity and its recorded end.
Every observed key contributes its own settlement deadline.
Once the terminal identity and position agree, the greatest settlement deadline preserves all future expiry answers for that tile.
A single typed row supplies both the segment link and its settlement state.
A collection receipt requires an expired settlement on every overlapping copy, even when that copy contributes no link.
The [reclamation frontier](reclamation.md#pending-segment-attempts) accounts for rival keys even when they are outside the authenticated segment chain.

An erase is purged only when every copy in every region is gone (spec/erasure.allium, `PurgedOnlyOnceEveryRegionCovered`).
A pass records every target keyring before its first swap and settles the entire registered cohort before audit.
Each close follows the primary through the greatest registered generation of that ring.
The pass keeps the KeyHome receipts locally until the last close finishes.
A terminal receipt needs no more work.
For a live receipt the pass confirms the current primary revision, following any advance including an ordinary edit or retirement.
Only then does the keeper upper bound start the reader wait for this digest.
The pass rereads the digest after recording and repeats on growth, including a new attempt on an existing ring.
Until every recorded keyring settles the erase answers pending against its 30-day legal deadline.
A keyring that settles behind keeps the erase pending and fails the pass (`rtdb.multi/erase-recovery-behind`); a recorded keyring the primary does not hold fails it with `rtdb/unit-key-missing`, since a keyring is only ever retired and nothing then confirms the recovery copy gone.
A recovery region out of reach therefore shows as an overdue pending erase and a failing, paging pass, never as a receipt.
A keyring retirement still in flight leaves the recovery copy readable, and a fallback read may serve it, so an erase counts a retired keyring only once it settles retired, and collection keeps a retired keyring's record and fails its pass until it does.
A publication whose keyring create met a stored keyring (an earlier attempt that the recovery region did not acknowledge) settles it and seals under the stored keyring.
A generation `BucketKeyService` destroyed only in the serving region reads `Destroying`, and a series destruction destroys it again until both buckets hold its tombstone.
For a pure Parquet output, `cold_object_scope` combines the compartment digest and immutable data object name.
`PublicationKeys::for_compartment` uses that scope within the lineage.
`File::cold_compartment` checks the expected ring and the separate data and metadata ordinals.
A sibling output with the same unit has its own scope, so a compartment label alone cannot retire its key.
Its retirement is the retirement of any other keyring, and counts only once `UnitKeyrings::settle` answers `KeyringRegions::Retired`.

### What a region recovery promises

**No shipped build runs any of this, because `RecoveryActivation` is closed.** This section and the ones after it on regional recovery say what the code does once the owner opens the gate. Today the loss of a region loses its Cells.

- A replacement holds every commit of its source at or below the certified cut, and none above it.
- Each database has its own cut. One that the newest pass did not certify keeps the cut it had, and the manifest names it with the census time of that cut (`CellManifest::behind`). So a loss can bring two databases of one Cell back at different times. The cuts of one pass are not of one instant either, since its census reads the heads one after another.
- A commit above the cut is lost, also one that was acknowledged. An acknowledgement waits for the keepers of the serving region and never for the partner region.
  What a loss costs one database now is the distance from the covered version to its newest acknowledged version. RTDB's own records take versions too, so the distance never understates the commits.
  An operator sees it for every database that a node writes (`rtdb_region_uncovered_commits`), with a time of the keepers by which its cut holds every commit (`rtdb_region_covered_timestamp_seconds`). `RtdbRegionCoverageStale` and `RtdbRegionUncovered` page on both.
  A database that no node writes, because it is parked or has no route, has no such metric. After every pass the recovery node therefore asks for each kept image whether an import would accept it now, and raises an incident for a database that has none after two passes or whose image no import accepts any more (`region_recovery/pass_step.rs`).
  While an erase of whole rows is open, the data is copied and yet a loss brings nothing of the database back ([Erases](#erasure-across-regions)). The certificate, the Cell manifest and the wire form say so with the version of the newest such erase (`open_erase`). The two metrics then show the database as not covered at all.
  A caller reads the covered version, the time of the cut and the time it was read in `recovery_coverage` of `ServingScope` and `ConfirmScopes`, and compares it with the version of its newest receipt.
- By default nothing bounds that distance: a cell whose shipping stops goes on acknowledging. `recoveryShipping.maxUncoveredCommits` bounds it for each database. The writer then refuses the user write whose version would lie further above the covered one (`rtdb/region-uncovered`, busy, nothing written) until a newer image covers more. So a loss costs at most that many user commits.
  Every node reads the newest cut every ten seconds, and an older reading only refuses more. The limit counts from the cut also while an erase of whole rows is open, since an erase never stops the writes. An erase-only write is never refused, and a retry of an accepted write is still answered.
  The limit turns a fault of the shipping into refused writes. A database that cannot be certified reaches its limit, and the others do not. Set it well above the versions that the busiest database takes in one shipping period and one pass.
  Leave it off in a replacement Cell whose recovery region is the lost one: no image can be certified there, so every write would soon be refused. A database that no image holds yet counts from the version its birth inherited, and an imported one from zero.
- A caller learns before a loss what would survive it: `recovery_coverage` names the covered position and version, and is absent while an erase of whole rows is open. An effect outside the database must wait until its cause is covered.
- A caller learns after a loss what did not survive: the replacement is another database in another Cell, and its signed birth names the source and the certified cut. A commit of the source with a later version is not in it.
  The old Cell's address never leads to the replacement, so no caller reads a shorter history without knowing it.
- The old region gets no second writer. The committed fence retires the source Cell's writer generation for good, in a witness that a majority of three regions keeps. An enrolled writer reads it before each send and again before each acknowledgement, so a commit that lands after the fence is never acknowledged.
- A source that returns answers no read. Its nodes read the same witness before they serve, and once a second while they serve (`region_recovery/enrollment.rs`). A retired generation refuses every answer for good (`rtdb/region-replaced`), and such a node still starts, so that its maintenance runs.
  A node that was running when its region was cut off answers for at most 30 seconds after it last reached the witness (`OBSERVATION_LIVES`), and an answer it released then may still be on its way for the 30 seconds of its delivery window.
  The check stands where every read is admitted and again where every answer that can hold a row is released (`WriterHandle::read_masks`).
  It returns a `RegionServed`, and each constructor of a `Cleared` value that an erase can reach takes one, as does each check that judges custody. A new answer path that forgets the region does not compile. Replies that name positions, routes and leases but no row are not refused.
  This makes a healthy region depend on the witness. Its writes already stop at the first failed witness read. Its reads now stop too, 30 seconds later (`rtdb/region-unwitnessed`), and no new node starts until the witness answers. That needs the loss of the witness table for this region: either DynamoDB fails here, or this region is cut off from both others.
- The old region still holds rows that the replacement erases later, under live keys. `inherit_birth` records the lost Cell, its region and the declared loss for the whole fork family before the family's first birth here, and `replaced_regions` reads the list for every member.
  `rtdb_erasure` `settlement/source_region.rs` then keeps each erase of the family pending. Once this storage domain owes nothing, the status names each such region with the time of the certified cut (`ErasePending.replica_unavailable` on the wire).
  An erase of a row that was written only after the import waits as well. The source may have acknowledged commits above the certified cut, and the replacement cannot know what they wrote.
- That wait ends when an operator states that everything the lost Cell stored is destroyed: its objects, its recovery images in every region, its log on the keepers and the keys of each.
  `rtdb failover-region destroyed` gives Control the statement for one declared loss. Control signs it, and the designated recovery node records it once for the storage domain (`record_region_destruction`). It covers every family that the loss brought here, for good.
  This is also the only discharge of a region that returned. Its writer is retired for good, so it can accept no erase from the replacement.
  Every storage node checks the signature before it ends a wait, under the trust root that its host registered (`UnitStore::with_statement_roots`). The erase engine names no signer.
  A hosted Cell registers `ControlStatementCheck`, which judges its own Control against the trust history that the founder entries use. Only that check forms the value that ends a wait (`CheckedDestruction`).
  RTDB cannot check that the statement is true, and a false one makes erase receipts false. So each receipt names the lost Cell and the digest of the signed statement (`PurgeReceipt.lost_regions`), and is never dated before the statement was recorded.
- The lost Cell may also hold commits above the certified cut, which exist nowhere else and go with it.
  Whether somebody has to keep them, under a legal hold for example, is for the caller to settle before anything is destroyed. RTDB asks for no decision about that, and neither the order nor the signed statement carries one.
  Nothing but the statement waits for it: the replacement is imported and serves, and the erases go on waiting.
- An erase that waits for a lost region past its deadline misses its deadline, or the caller has a reason to keep the region. RTDB cannot tell which, so it reminds once a day and asks to settle that first. The issuer's frame follow-up reviews the lost regions every hour, and from seven days before the deadline it raises `rtdb_erasure_lost_region_held_total` with each lost Cell and declared loss.
  A drop raises the same incident on each pass of its disposal. The disposal does not wait for the lost region, and `Dropped.unreadable_by_micros` says nothing about it.
- The replacement answers for the source's own erases that had no receipt yet, because the image names them. Each stays pending until every lost region is stated destroyed, and then it has a receipt that rests on those statements ([Erasure](erasure.md)).
  It does not answer for an erase whose receipt the source had already published, for one that stood only in the image of an earlier loss, for an erase of the source's own ancestors, or for one that the image could not name yet. That is an erase above the certified cut, or one that was not acknowledged when the image was made. The family head can still hold such an erase, and then the replacement masks it and its status names the lost database alone. There the status names the issuer (`ErasureIssuedByAncestor`).
- A second loss forgets nothing. The certified image carries the lost regions of its own source, and the import adds the source to them. Each needs its own statement.
  The image also carries the statements that the source's Control had taken. The importing Control signs each for its own Cell and records it before the birth (`ImportedHistory::take_over_destroyed`). A statement that the source took after the image was made is not carried, and the operator repeats it.

Not built, and it blocks the activation of regional recovery:

- An erase can be acknowledged and stand in no family head, and then a recovered descendant of its issuer shows the erased rows.
  The descendant normally learns the erase from the issuer's ledger and masking mark, and both are lost with the source region. After a recovery it learns erases from the family head alone. Only the E4 erase seal writes them there, and its gate (`EraseActivation`) is closed too.
  The import refuses an image whose log records above its base root hold an erase that the family head lacks (`rtdb.writer/recovery-erase-unsealed`), and writes nothing. It refuses in the same way where the image names an open erase that the family head lacks, also below the base root: one of its source, or one of another database that the source had resolved. That covers only what one image shows. It does not see an erase above the certified cut, nor one that was not acknowledged yet when the image was made. The image of a descendant does not show an erase of its issuer that the descendant had not resolved yet, nor one that stood in the issuer's history before the fork and is still open.
  So the order of the gates decides. Proposed: `RecoveryActivation` opens only after the E4 seal runs for every erase before its acknowledgement, and after the family head holds each older erase that a descendant still owes. The owner decides this.
- The family head holds only erases by unit. An erase of whole rows has no family effect, so an image with one above its base root, or with an open one anywhere, is always refused. A newer base root does not help. The next image after its receipt does.
  Each such image raises `rtdb_recovery_image_not_covered_total` when it is made, so an operator knows before a loss that the database would not come back. It is shipped all the same: the image before it lacks the erase and would show its rows. The certificate names the erase, so `recovery_coverage` is absent and the metrics of the covered cut show no coverage until the receipt. An image that names one is never kept for the next pass, and a parked database gets a new image once the erase has its receipt, so the database is covered again after that pass. The log line says by when the erase has to end, unless a hold keeps it. An image with an open erase by unit that is not sealed yet raises nothing.
  Such an erase gets a family effect, which is designed below and not built.

### What has to be built before recovery opens

Each of these is a condition of `RecoveryActivation`, besides the ones that this section and the next name.

| Name | What is missing | What stands already |
| --- | --- | --- |
| **The keys of a lost Cell's buckets** | After a declared loss nobody destroys the keys of the lost Cell's images, because only that Cell itself does. The surviving copies stay, and the images stay readable for whoever holds them, with rows that people asked to erase. The replacement Cell that the settled loss names has to destroy them: each bucket that is live in the witness and past its expiry for certain, with a role that can neither read nor decrypt a key. The deed is idempotent, so it does no harm if the lost region comes back. | The keys have a path of their own (`keys/<domain>/recovery/`), so a grant can name them alone. Until then an operator destroys what the lost Cell held and states it (`DestroyedRegion`). |
| **Held databases of a lost Cell** | A legal hold does not keep an image: it ends with its bucket. After a declared loss each database whose cut says anything but `HeldRows::None` has to raise an incident at once, with its id and its deadline, and has to be imported by itself, the nearest deadline first. The export has to read the hold table at the cut for that. | The certificate and the manifest have the word (`HeldRows`). It says `NotKnown` for every database until the export reads the holds. |
| **A family effect for an erase of whole rows** | The family head names no erase of whole rows. So after the loss of a region the import refuses every image that was made between such an erase and its receipt, and nothing of that database comes back. The effect that [the proposal](#proposed-a-family-effect-for-an-erase-of-whole-rows) describes has to stand before recovery opens. | The refusal, and `recovery_coverage`, which is absent while such an erase is open. |
| **The family material of a lost Cell** | The designated node of the partner reads it in the lost Cell's history bucket with its own role, and that bucket refuses every role but the nodes of its Cell and the declared-loss reader. So no declared loss opens. The node has to read it in the reader session, after the loss is admitted. A grant to the node is no repair, because the node could then read before a loss is declared. | The reader role and its session. `verification/storage_rights.py` names the difference until it is gone. |
| **A held database that cannot be imported in time** | The owner decides whether its held rows are lost then, or whether its image stays readable longer, together with rows of the same database that people asked to erase after the image was made. | Nothing. The held rows go. |

#### Proposed: a family effect for an erase of whole rows

**Not built. It closes the last case in which the loss of a region brings nothing of a database back.**

The family head names each erase by unit and none of whole rows, since `FamilyEraseEffect` holds units only. So the import refuses every image from such an erase to its receipt.

- **The effect names the rows by digest.** It becomes a choice of two forms. The form by unit stays. The form by rows holds the times of the erase, the number of its pages and one digest over them. The pages are those of the ledger entry in the same encoding: for each table the row ids and the exact versions, without a key or a value. The head stays small, however many rows an erase names.
- **The pages lie in both regions before the head names them.** The seal copies them under the key of the family, reads each back in both regions, and only then prepares the revision. The erase is acknowledged after the revision is committed, as an erase by unit is. A stop before that leaves pages that no revision names, and a retry writes the same bytes.
- **No member owes a resolution.** An erase by unit needs one in each member, because the unit can stand on rows that the issuer never had. An erase of whole rows takes versions of the issuer's own history. A fork shares those up to its fork point, and `within_source_prefix` already cuts the masks there. So a replacement applies the rows as masks at its birth, and nothing about them stays open in its root.
- **The import reads the pages before it writes anything.** It checks the digest, forms the masks and leaves the rows out of the projection. A page that is missing or differs refuses this one database, as a head without the erase does now. `ImageErases::answered` accepts an open erase of whole rows whose closure has the same digest as the list of the image.
- **`open_erase` keeps one meaning: an open erase that the family head lacks.** The next image after the seal covers the database, so the coverage is absent for minutes and no longer until the receipt.
- **The pages end with the erase.** They go once a revision has retired the effect and no live image can still ask for it. They hold row ids, which are derived from keys, so they must not outlive the images.

What it costs: one copy of the pages in each region, and one round to the family witness before the acknowledgement of each such erase. Today only an erase by unit pays that.

What has to be decided or proved with it:

1. The domain of the stored effect gets a new version, and so does the list of open erases in an image. An old head is refused.
2. The law to prove: a replacement shows no version that a closure of its image names, and hides none that no closure and no erase in its own history names. The second half matters here, because a wrong digest would hide rows that nobody erased.
3. It runs behind the two gates that are closed today (`EraseActivation`, `RecoveryActivation`) and changes nothing before they open.
4. It doesn't help an erase above the certified cut, or one that was not acknowledged when the image was made.

The other way is that a database with descendants refuses such an erase once recovery runs. It is simpler, and it refuses a lawful erase request. So it isn't proposed.

### Where the way back can stop

**No shipped build runs this, because `RecoveryActivation` is closed.**

The way is: the barrier, an image of each database in both regions, the manifest, the declared loss with its fence, the import, and the first write of the replacement.
What comes back is the newest published manifest alone, and a pass takes no database's cut away (`RTDB.System.RegionReturn`).
The test `after_the_loss_of_a_region_exactly_the_newest_cut_of_each_database_comes_back_and_takes_writes` in `cell/src/lifecycle/region_recovery/whole_way.rs` runs the way over the production objects.

| Where | What stops it | What ends it, and who sees it |
| --- | --- | --- |
| The whole way | This build runs none of it (`RecoveryActivation`). | A deployment that configures recovery logs an error at the start. |
| The images | One database gives none: its seat moved, an object of it is damaged and has no whole copy, it has no route, or its buckets are not there. It keeps the cut it had, and the others go on. | A moved seat is over with the next pass. A damaged object stays until its bytes are put back. The log names each such database, and `RtdbRegionCoverageStale` pages. |
| The list of the open erases | An image names every erase that has no receipt yet, and the list may take as much as `domainStorage.eraseLedgerBytes`. A longer list makes no image, and the database keeps the cut it had. A park of such a database fails too, because its image has to be certified. | The log names the database and the sizes. Raise `domainStorage.eraseLedgerBytes`, or wait until erases have their receipts. |
| An open erase that the family head lacks | The import refuses the image (`rtdb.writer/recovery-erase-unsealed`). For an erase of whole rows that is every image from the erase to its receipt. | The next image after the seal or the receipt. After the loss nobody makes one, and the database does not come back. |
| The restorable floor | A caller of `RaiseFloor` raises the floor of a database above its cut. A loss before the next pass brings nothing of that database back. The others do not notice. | The next pass. |
| A parked database | Its image cannot be made again. It goes on with the old one until that one expires, and then nothing of it comes back. | The log names the database on each pass. |
| The space for the images | Nothing deletes an image, so each pass adds one of each database that was written to. | The owner decides who may delete them ([cost](second-region-outage-proposal.md#what-the-images-cost)). That is a condition of `RecoveryActivation`. |
| The end of the images | An image ends with its bucket, `windowSeconds` after the start of that bucket. | See below. |
| The import of one database | Its copy in the recovery region is damaged. | Only this database does not come back. The others do. |
| An immutable database | It is never imported. | Nothing. Its records do not come back. |

**A loss has a deadline.** Nobody makes a new image for a lost Cell, so all of its data ends with the buckets of its last cut. Counted from that cut this is at least `windowSeconds` less `widthSeconds` for a database that is served. With 4 hours and 1 hour that is 3 hours.
Every database has to be imported before. The window is short on purpose, since an image outlives an erase by no more than it.
`rtdb failover-region cut` shows the databases of the last cut, each with the time at which its image ends. Choose `windowSeconds` by the time that people need to declare a loss and import every database of the Cell.

### What a rebuilt cell receives

**No shipped build runs this, because `RecoveryActivation` is closed.**

A region loss is a Control-declared event; RTDB decides nothing about it.
A cell rebuilt in the recovery region is a new RTDB cell: it gets fresh registers, a fresh deployment and identity, fresh pool signers and fresh grant roots, and its callers mint fresh roots of their own.
It receives history, never keys (RG-673(2)): whatever Control restores into it arrives as history, which the new cell seals under its own keys.
A `RecoveryCertificateEnvelope` is a proof kind and bytes that RTDB alone reads.
A caller verifies one with `verify_recovery_certificate` (`rtdb_adapter_api::evidence::recovery_envelope`) against trust roots that it obtained apart from the envelope, and learns the certified digest and each database's recovery point.
The same entry point judges a hosted quorum's certificate under the key-home view, and an embedded database's committed frame under the authority that certifies its writer. A proof of one kind is refused under the root of the other.
No RPC hands out a hosted Cell's certificate and view: Control verifies them itself, and answers what follows from them.
The view carries the Cell writer generation from the same observation: the serving generation, which a declared loss must name as its expected generation, with any loss already admitted against it and that loss's current reader expiry, or the settled fence with the current expiry of its grant.
Control reads the expected generation there; no operator supplies it.

`rtdb.admin.v1.RegionAdmin/FailoverRegion` is the one call about a lost Cell. Control of the replacement Cell serves it on its operator listener, and it names the lost Cell and carries one order:
- `read_cut` answers the newest certified cut after Control verified it against a fresh key-home view: the digest of its manifest, each database that can still be taken over with its covered version and the end of its image, and the databases that cannot. It runs under a read permit and changes nothing.
- `take_over` takes databases over. It carries the id of the loss, the digest of the cut that the caller read, and 1 to 64 databases, each with the id under which it goes on.
- `destroyed` records the statement that everything the lost Cell stored is destroyed.

A takeover runs so (`RecoveryLifecycle::failover`):
1. It reads the newest certified cut. Another digest than the one named is refused, and so is a database that the cut cannot restore or a replacement id that the cut names. Nothing is fenced then.
2. It admits the loss with a reader grant of six hours, and fences the lost writer. Each repeat moves the end of the grant.
3. It imports the databases one after the other. One whose replacement id was spent before its birth is freed from that id instead.
4. It signs a `FailoverCertificate` once every database has its end, which is that the replacement serves or that its id was spent. The certificate names the loss, both writer generations, and for each database the covered version and its signed birth. Its COSE domain is `rtdb/recovery/region-failover/v1`, and `verify_failover_certificate` checks it under the key of that Control.

If a database has no end yet, the call answers its error and says that it may have had an effect, because the fence stands by then. The other databases are taken over all the same. A repeat finds what stands and goes on.
The admission carries Control's loss decision with the expiry of its partner-region reader grant; the writer authority records that decision in the writer journal against exactly the generation the loss expects (`WriterJournal::admit_loss`), and only if the loss names the newest certified cut, then compares the admitted loss and the enrolled Cell-wide writer generation.
The same admitted loss may renew its reader grant, before its fence settles and after it: an admission naming a strictly later, still-live expiry records the renewal (`CellChange::RenewReader`). So a grant that ended strands neither the loss nor a database that is still to be imported.
The fence itself (`WriterFence`) carries no expiry and never changes, so a birth, an import record and an exposure that name it stay valid across a renewal. The end of the grant is in the witness alone (`ReaderGrant`), and each reader takes it from there.
An import reads only the newest cut, and only if the loss names it. So a loss that names an older one is refused with a conflict, and the caller reads the certificate again. Once a loss is admitted, the source Cell publishes no further cut, even while it still runs. Lean `RTDB.System.RegionReturn` proves from the two that a fenced Cell always brings back its newest point.
Renewal is monotone and retry-stable: a retry naming the recorded expiry is applied, an earlier expiry never lowers it and fences only under the recorded one, and any other loss is fenced.
The committed receipt permanently retires the lost Cell's writer generation and binds the exact manifest.
Enrolled writers read the same authority before sending and before returning an acknowledgement.
A keeper acknowledgement received across a failed authority check has an indeterminate outcome.

After an import Control reopens its evidence before it admits the replacement (`read_surviving_certificate`).
It opens the named database's certificate and image from the partner region's own seals through the partner-region reader and the partner generation from the live key-home, then reopens the Cell witness.
That works after the source writer is fenced, and no caller is told of it.

The import of a database takes the fence, certificate and exact source-to-replacement database mapping.
The reader grants only exact object reads under the manifest prefix in the partner bucket.
Reader admission is a keeper judgement, never a host-clock one (Phase 20 G20).
The designated recovery node takes a fresh cell-clock round of its own pool's keepers (`rtdb_cell` `PoolKeeperClock` over `rtdb_log::KeeperTime::scope_round`).
`ReaderGrant::admit_reader` (`rtdb-keys` `reader_live`) then judges the grant's expiry with Logkeeper's `judge_witness`, and only `NotYet` admits: the round's ceiling lies strictly before the expiry.
It judges at opening, at exposure (`RecoveryExposure.now`), at the lineage hand-off (`inherited_lineage`), and before and after every object read (`ScopedReader`).
The judgement that admits each act is the one on a round begun after the act completed, and the act's result is discarded on refusal: the regional opening, the exposure's image, the lineage key and each object read (Logkeeper `Lease.use_precedes_end` covers only an act at or before the admitting round's start).
The round before an act only refuses early; an exposure registration that a later round refuses stays recorded, which over-states custody and never under-states it.
Control, which has no keepers, keeps only the structural checks (`verify_fenced_database_cut` judges no time).
The recovery witness's own time (`WitnessTime`, wall clock plus `clock_error_bound_ms`) stands in no record. It refuses a cut whose bucket, and a loss decision or fence whose grant, it reads as expired: refuse-only.
The family witness and committed tenure evidence come from independent key-home ports.
The family chain opener holds read ports for the independent witness and the partner material.
Before decrypting an object, the import checks the exact surviving bucket generation again.
Exposure registers the replacement's custody against the fresh family head, live bucket and settled loss.
The installation port seals the checked image under the replacement's own keys and durably binds its receipt to the replacement birth.
`DeclaredLossBirth` signs the selected loss and the exact database certificate, covered position, covered version and committed replacement birth digest.
The database certificate (`through_version`), the Cell manifest's `DatabaseCut`, the advertised `CoveredCut` and the birth binding each carry the source's logical version at the cut as `covered_version` beside the keeper position `covered_position`.
The two coincide only on an aligned stream with no offset, so after an in-place restore or an Empty-based replacement consumers compare a version cut with `covered_version` and never with the keeper position.
The verifier needs an independently authenticated replacement signer and birth digest.
`OperatorRecovery::commissioned` assembles that lifecycle with `CertifiedImageBuilder` and `RegionalReplacementInstaller` (`rtdb-cell` `lifecycle/region_recovery/installer.rs`).
The installer refuses an image whose cut disagrees with the certified database cut, then claims the replacement and the source database's import in the `region-import` Control registers.
`region_recovery/import_run.rs` decides the order of these acts.
The source's import record names one replacement, and only a repeated order of an operator frees it from one that can never be born. So it is created last: the replacement's claim names the source, its route is reserved in the recovery pool, its id is looked at once more, and the claim vouches for it.
An id that a database of the Cell has or had is refused (`rtdb.multi/claimed-id-taken`), its claim is given back, its route is given up, and the source can be imported under another id.
The loser of two imports of one source gives its id back in the same way.
At most one of a birth and an import writes anything under an id (`claim_run.rs`, `verification/verus/id_claim`).
A birth writes its record before anything in storage, then reads the route, and goes on only if no import holds it and the record is still its own.
An import reserves the route and then looks for a birth record.
If each sees the other, both give way: the create or fork is refused with `rtdb.multi/claimed-id-taken`, the import gives its reservation up, and each goes on under another id.
Whoever fences an id for good takes it with a record in the same way first (`LifecycleActs::fence_unborn`): the timer of a birth, and a fork whose parent forks no more. So nobody fences the id of an import.
Nobody takes a record back. The timer of a refused birth ends it, and waits while an import holds the id. An import that has the id replaces a record that lost it.
So a refused fork keeps its birth record until its reservation ends, and the same child id with another source, cut or audience is refused until then (`rtdb.multi/claimed-id-bound`).
It bears the replacement through the `ReplacementHistory` data-plane port as the `SucceedsLoss` successor at the certified logical cut, signs the `DeclaredLossBirth` bound to the fenced generation, settles the import record and only then admits the replacement.
An exact retry reads the recorded signed binding directly.
Before admission, Control rereads the witness, rechecks live coverage against the same loss and verifies the signed binding.
The birth register independently supplies the expected root digest.
A competing fence or mapping is refused.
When reopening an unfinished birth, both the writer and the designated node compare the root’s complete ordered erase obligations with the checked image through `ImportedRoot::matches_birth`.
An additional committed erase at the same source cut prevents reuse of an earlier projection.
`ImportedHistory` (`region_recovery/history.rs`) is the production `ReplacementHistory`.
It refuses a ledger and an image or point that disagrees with the source, takes the replacement's tenant access only from the checked image renamed into its own realm, and records each birth once in the `region-import` registers, so an exact retry returns the first committed digest and any other cut or birth facts are fenced.
A replacement inherits its source's fork family, as an in-Cell loss successor or fork does: identities and credentials are the replacement Cell's own, but data keys follow the family.
The import opens the family's lineage key through `RecoveryAuthority::inherited_lineage` (the witness authority's `source_lineage`, given only behind a settled writer fence, a live reader grant and a live bucket), and `ImportedHistory` refuses a key for any founder but the certified bucket's.
The import records its birth in the family, reads the keepers' clock and goes on only while the images of the family have certainly not ended. Then it adopts the key and publishes the root.
The disposal of the family's last member here destroys the key only after a round by which the images have certainly ended, over a list of the members that it reads after that round.
So an import that went on is on that list, and a refused one adopts nothing.
The timer of a refused attempt fences its head slot once the images have ended and orders its disposal. A database that was born, but that Control never recorded or whose route was never published, is reported to an operator once the images have ended (`region_recovery/import_end_step.rs`), and keeps the key.
Until then a repeat of the same import finishes it. After that an operator without a grant suspends it and drops it by its id.
The disposal of a database gives up a route that was reserved for it and never published, so that its pool can retire.

What an operator does about a failover that does not end:

1. Repeat the same `rtdb failover-region take-over`, with the same replacement IDs, while the images of the databases last. It goes on where it stopped, or returns what stands.
2. If it answers that a source is bound to another import, ask which replacement ID the first attempt used, and repeat with that one.
3. If the certificate says `id_spent` for a database, name that database again with a new ID, under the same loss.
4. If the ID is spent and the call still answers an error, the witness of the lost cell names the replacement or cannot be read. A named one was born from the source's image or can still be. RTDB opens the image for no other one. Only the database that was born from it can continue the source.
5. If an incident says that an imported database is unfinished after its images have ended, no import can finish it. It has no name, so suspend it by its ID and drop it by its ID, and name its pool in both orders. The suspend seats the first writer where none ever opened. Drop only what nobody needs: with the image gone, this database is the only copy.

A failover frees a source only after its import failed, and then in this order: the import record names this replacement without a receipt, the ID is spent, and the witness of the lost cell gives the replacement up and names no other one (`region_recovery/release_run.rs`, `verification/verus/release_run`).
A read that fails counts as a refusal, and then the call answers the error of the import. Control logs each source that it freed, and the record keeps the release until the next import binds the source.
The recovery node looks at the ID before it opens the source's image, so an attempt under a spent ID does not make the witness name it.
An attempt that looked just before the ID was spent can still be named before the release. The witness takes that name back only if the head slot of the ID is fenced, because then nothing was ever born under it. It never names a replacement again that it gave up, so a late attempt is refused after the release (`witness/exposure_slot.rs`, `verification/verus/exposure_slot`).

Control arms a timer before it makes that reservation (`ImportedHistory::reserve`). It fires after the images have ended. If the import wrote nothing else by then, the timer spends the id, and the disposal gives the route up.
Before the storage plane bears the replacement, `KeyHomeLineageSecrets::adopt` wraps the key under this Cell's own KMS in its key home (a retry finds the same key; another key or a retired family is refused), and `inherit_birth` records the region the family was taken from, then lists the replacement in the founder's permanent register, then records it as a member of the family whose founder was never born here.
That replacement is a root of the family in this domain (`family_root`), so disposing the last such root destroys the adopted key and its fork-fence slot like any founder's, and erasure reaches every keyring of the family here.
After the storage plane bears the replacement, `ImportedHistory` requires its lineage to be the certified founder's, held in this Cell's key home; no source bucket key generation or credential reaches the replacement.
`admit` records the replacement as succeeding its source (`NamedRecord::succeeds`), so it inherits its family founder as a loss successor does.
The founder's stale-work authority lived in the lost Cell's Control registers.
The certified base image carries it (`ImageBase::founder`, read by `WriterImageSource` from the source Cell's verified founder entry for the witness-certified founder), and `ImportedHistory` re-establishes it with the inherited birth through `ControlRecords::inherit_founder_authority`, signed by this Cell's Control under its own founder trust, never at a caller's bound.
An entry already held for the family is raised to the certified bound when lower and otherwise kept, so `ReadStaleWorkBound` and `RaiseStaleWorkBound` work for the inherited family here.
The born replacement has no Control birth record, so no route, attachment or capability reaches it until `admit` records one from the facts its birth fixed, against the signed receipt's replacement, source and birth digest.
`CertifiedImage::check_certified` returns the `ImageBinding` the replacement is born under: the exact database certificate digest, the digest the signed inventory records for the base object, and the certified keeper position and logical cut.
`ImportedHistory` refuses a birth whose binding disagrees with its checked image before the storage plane writes anything, and records the binding's digest with the birth, so a retry from another base or certificate is fenced.
The birth root names that binding in place of a source keeper checkpoint, which the replacement Cell never holds.

`ImportedRoots` (`region_recovery/root.rs`) is the production `ReplacementRoot`, and `Seats::replacement_root` builds it over the pool's storage domain and log for a host to pass to `ImportedHistory::new`.
Logkeeper admits exactly five root bases (IDEAL §0.2, Ruling 4), and only `Empty` names no checkpoint, at position zero, so the replacement begins an `Empty`-based log of its own at position zero.
Its stream is aligned at the certified cut (`FrameCoordinates::aligned_at(0, frontier)`), so it keeps the source's versions and system times while its keeper positions are its own.
Its birth root is `ColdRoot::Imported` (`ImportedRoot`), opaque to Logkeeper: it names the `ImageBinding` and the replacement's own catalog at position zero, whose `RootPublish` has the cut's version as its frontier and the cut's time as its `t_through`.
`DatabaseOpener::import_image` builds that catalog.
It stages the base closure's plaintext in memory under the inherited lineage, so the source's pages and files read back by name and digest and no source object reaches this Cell's store.
It opens the source's catalog from the base publication and applies the committed suffix at its own positions, checking each record's version and time against the image.
It re-identifies the fold as the replacement's (`DbHead::imported_birth`): same lineage id, no fork edge, ancestors or caps, succeeding the source's loss.
It drops the source's staging directory and release ledger, whose pages the image does not carry: a publication belongs to the database it was staged in (spec/writer.allium).
Then it projects every row and version at the cut into new files sealed under the replacement's own publication and genesis upload tag, through the filtered fork's projection (`Projection::files` with `Selection::Whole`) and `write_root`.
The base closure holds every file the suffix's catalog publications name besides the base root's, so the suffix fold reads a pending flush's files from the staged copy too.
A closure's effect is a family erase by unit (`FamilyEraseEffect`, `rtdb-keys` `family_state.rs`, `rtdb/recovery/family-erase/v1`): the erase's admission time and recorded in-flight bound, its legal deadline and the digests of the units it closed, as the issuer's erase ledger entry records them; the closure link's issuer and position name it, as `Entry.resolves` names a family erase.
`FamilyClosure` and `CertifiedImage::apply_closure` refuse any other effect bytes.
The image's applied closures are not projected away: the imported root carries them, ordered by issuer and position, as `ImportedRoot::owed`, since no ledger of the partner domain records them.
Opening the replacement from that root projects their masks into its `ErasureReader` (`owe_from_birth`), merged into every refresh as erases another database of the chain issued, so reads admit them under the family mask and a write of a closed unit is refused from birth.
Every reader that opens the imported root holds them too: a live reader seat, a sealed reader of a replacement that ended before its first root of its own (its `End` head retains the imported root) and an ended member reader replaying its final suffix over that root.
The woken writer resolves each through the ordinary `FamilyResolution` before it serves (`hold_family_closure` no longer skips a database whose chain is itself alone while it owes one), and `require_family_resolved` refuses its first flush until it has; its own ledger's resolving entry then keeps the units closed under every later root.
The root object goes first and joins the inherited family (`inherit_birth`); the parked `Cold` head is then created on it, and its first writer appends the `SucceedsLoss { lost: source, start: At(point) }` genesis (`GenesisAppend::Imported`) at position one, a forked birth that names no fork catalog.
The committed birth digest is the digest of the birth root's bytes, which the head names, and an exact retry finds the same root and head.
Replay opens an `Imported` birth with `roots::open_imported_birth` and continues at position one on the aligned stream.
Collection walks the imported catalog as the replacement's current root, and erasure reaches every imported object through it, until a root of the replacement's own supersedes it.
A boundary root recovered without a writer from a replacement's history carries what is still unresolved as `RootRef::owed`, and a child born on that root as `ForkRoot::owed` ([erasure](erasure.md)).
The root register keeps the imported catalog at position zero from the first wake on, and `RootRegister::published_objects` leaves that entry out, so a replacement without a root of its own counts as unflushed for a declared loss, a disposal, an erase and a recovery copy.
An in-Cell loss successor of a replacement that never flushed inherits its imported root, naming the replacement as `lost` and reading its catalog through a birth root reference.
Exporting a replacement's image before its first root of its own stays refused, as for any database.
An in-Cell loss succession authenticates its own birth with the existing signed Logkeeper birth frame.
The source Cell's recovery key bucket and domain-key replica continue to settle source erasures until retirement.
No function drives that retirement yet: the replacement's erase plan reads its own storage domain, so nothing makes the source's own files and staged parts unreadable after a regional replacement, and every erase of the family stays pending ([above](#what-a-region-recovery-promises)).

`KeyHomeRecoveryKeys` (`rtdb-dr-recovery` `family_head/recovery/witness/authority.rs`) is the production `RecoveryKeys`: the storage domain's `BucketKeyService` and lineage keys as opened in one region, whose primary medium is that region's key bucket under the domain key's regional replica.
It opens only its own domain's buckets and only their two regional generations, never the escrow, and derives the bucket key from that generation's master bound to the exact bucket (`BucketKeyService::derived_key`), never the master itself.
A regional replacement inherits the source lineage, so `RecoveryKeys::source_lineage` also opens the source fork family's lineage key from the recovery-region key replica for the replacement to re-wrap under its own key home; `WitnessRecoveryAuthority::source_lineage` hands it out only behind a settled writer fence with a live reader grant and a live bucket.

### Recovery witness

**No shipped build runs this, because `RecoveryActivation` is closed.** A node opens no witness table until then.

Every quorum-confirmed fact of whole-Cell recovery lives in one recovery witness, `rtdb_dr_recovery::family_head::recovery::witness::RecoveryWitness`.
It implements the family witness, the Cell writer journal, the coverage journal, the Cell coverage and recovery reads, the certificate publication journal and the exposure registrations over one narrow port, `WitnessRegisters`: a strongly consistent single-item get and a version-conditioned single-item put.
Production backs that port with an Amazon DynamoDB global table in multi-Region strong consistency (MRSC), `rtdb_aws_dr::witness_registers::DynamoWitnessRegisters`, provisioned by `aws/terraform/rtdb-cell/witness.tf`.
The table has a replica in the serving region, a replica in the recovery region and an AWS-managed MRSC witness in a third region, the cell module's `witness_region`; MRSC requires exactly three regions.
RTDB runs no consensus of its own and no Raft: replica membership, log replication and the catch-up of a returning region belong to DynamoDB.

The design rests on these MRSC properties, which qualification must confirm on the deployed table.

- A put acknowledged by any replica is durable in at least one other region before it returns.
- A conditional put evaluates its condition against the latest version of the item, so it is a linearizable compare-and-set on that item.
- A strongly consistent get from any replica returns the latest acknowledged version; a replica that cannot reach another region refuses writes and strongly consistent reads and serves only eventually consistent reads, which the witness never issues.
- After the loss of any one region, the two survivors keep serving conditional puts and strongly consistent gets.
- A concurrent write to the same item from another region can fail with `ReplicatedWriteConflictException`.
- MRSC supports no transactions, no TTL and no local secondary indexes.

The witness therefore issues only `GetItem` with `ConsistentRead` and single-item `PutItem` conditioned on the item's absence or exact version.
A failed condition is a definitive refusal.
Every other write failure, including a replicated write conflict, a timeout and a lost reply, leaves the outcome unknown: the witness reads the item again and counts the put as applied only if the next version holds its exact bytes, and otherwise reports the prior use as unknown for the protocol to settle by its own exact read.
Because there are no transactions, every fact one protocol step observes atomically lives in one item.
The Cell record holds the Cell's issuer chain, the latest publication with its successor links, and the writer generation with its admitted loss or settled fence, so the latest manifest and the fence come from the same strongly consistent observation.
Its size does not depend on the number of databases, and a publication resets its successor links.
The live bucket generations with their class windows and restorable floors lie in 256 bucket pages beside it, each database on the page that a digest of its identity selects.
The read of the certified cut and the fence and import views read the pages of the databases they name after the Cell record.
That needs no common observation: a bucket is only ever closed and its floor only ever raised, so a later page can refuse a certificate and never admits one that the Cell record did not name.
A page keeps the latest expiry of the buckets destroyed on it and refuses to register a bucket that expires by then, so closed epochs leave nothing behind.
Each item is bounded below the 400 KB item limit, and a write that would exceed the bound is refused.
Family revisions, barriers and manifests are immutable create-only items; a barrier or manifest that exceeds one item is written in parts under its digest first, and its own item then names them.
A family head advances by creating the next revision's item after reading its committed predecessor, so exactly one successor commits at each revision, and a fresh head read probes successive revisions from a tip hint to the first absent one.
A database's newest certificate publication keeps its bucket class and never moves its fixed expiry or covered position back, so an expired newest publication rules out every older one.

The lost writer's fence retires exactly the serving generation the admitted loss expects, records generation `expected + 1` with the admitted reader expiry, and requires that grant to be live at the compare; only one compare can apply from that serving state.
The partner Cell's Control commits the loss admission and the fence in the lost Cell's record through the recovery-region replica.
It is the only principal outside the lost Cell that may put there: its identity policy (`rtdb-cell` `recovery_node.tf`) and the replica's resource policy (`recovery_partners.tf`) both condition `dynamodb:PutItem` on `dynamodb:LeadingKeys` being exactly that record's key, `cell/` and the Cell name's bytes in hex, so every other witness item stays unwritable to it, and the record's versioned compare-and-set admits only a put over the version it read.
An exposure registration is keyed by the loss operation and source database, binds exactly one replacement, and counts only if the family head read before and after the registration is the observed revision.
The partner's designated node registers it in the lost Cell's recovery-region replica, and is the only principal outside the lost Cell that may put there besides the partner Control: its identity policy (`recovery_node.tf` `RegisterSourceRestoreExposures`) and the replica's resource policy (`recovery_partners.tf`) both condition `dynamodb:PutItem` on every `dynamodb:LeadingKeys` matching `exposure/` and the lost Cell name's hex followed by `/`, so the designated node never writes the Cell record, a fence or another Cell's exposure, and every other partner node role stays read-only.

Witness time is the process's wall clock read after the strongly consistent read returns, raised by the deployment's `recoveryWitness.clockErrorBoundMs`.
No item of the witness holds it, so a host clock that runs past its bound refuses only what its own process asks.
No reader is admitted on witness time: the partner reader is judged on keeper rounds, as above.
Witness time's bucket-liveness checks (`check_live_bucket`, `reusable`, `rotation_due`) only refuse: a certificate opens only under generations the destruction journal still holds, so no read follows a bucket's tombstone whatever the clock reads.
That no publication is eligible is an affirmative answer, so `newest_eligible` judges the expiry on a fresh keeper round, and a round that straddles it answers unavailable.
Witness time destroys nothing: a bucket's generations are tombstoned only on an online keeper round that lies wholly at or past its expiry (`rtdb-dr-recovery` `family_head::recovery::buckets::ExpiredBucket`), and the witness closes only a bucket that was destroyed so (`DestroyedBucket`).
The witness counts the barriers in the Cell record (`next_barrier`), so no clock orders them.
A pass takes its number before its census, so one that is overtaken cannot put older cuts over newer ones.
The census time that a manifest carries is the floor of a keeper round that ended before the census began.
Each process uses the replica in its own region, through an AWS scope that admits only that region's DynamoDB origin.
A node mounts its writer enrollment and coverage read from the witness only once `RecoveryActivation` opens; until then it mounts nothing.
The declared-loss source assumes the admitted loss's dedicated `rtdb-loss` reader role with a session policy that grants only `s3:GetObject` and the prefix-conditioned `s3:ListBucket` under the manifest prefix and `kms:Decrypt` through S3 for that bucket, all before the reader expiry.

## Family-head commit protocol

**No shipped build commits a family head, because `RecoveryActivation` and `EraseActivation` are closed.**

`rtdb-keys` supplies the passive family-head protocol over the recovery witness and two independent regional material ports.
The material ports prepare the candidate and keep its referenced content in custody while its compare can still win.
Fresh reads open only the digest selected by witness ReadIndex.
The regional header bytes use the existing commitment preimage. The passive protocol decodes that exact stored content against the witness-selected founder, scope, revision and digest.
Recovery certificate preparation and restore consume the exact bucket opening from the live authority.
The opening carries the immutable class window, the signed restorable floor and the witnessed time used to check expiry before regional object I/O.
An exact retry reads the original journal revision if the live head has advanced past it.
The hosted provider interfaces mount the recovery journal, scoped opener, writer enrollment and checked image installation independently.
Deploy mounts the witness-backed writer enrollment and coverage read behind the activation gate, and keeps the operator recovery disabled pending the regional key opening, committed tenure and closure evidence, the checked image builder and the checked image installation.
The production activation remains closed until the owner completes the E2 qualification recorded in VERIFY-DEBT.

The production state root and regional material live in `rtdb-dr-recovery` `family_head/recovery/family_state.rs`.
`FamilyState` uses canonical CBOR under `rtdb/recovery/family-state/v2`.
It holds every issuer's newest mark, the retirement effects the revision introduces, the closures it applied and the optional prepared source effects digest for that revision.
Each closure continues its issuer's chain from the predecessor, and the header's state root is the domain-separated SHA-256 of that state.
No shipped build prepares or commits an erase seal, because `EraseActivation` always refuses.
The E4 erase seal would commit the published issuer ledger's family erase by unit as a `FamilyEraseEffect` in this state before the seal settles.
`RegionalFamilyMaterial` is the production `FamilyMaterial` and `FamilyMaterialRead` over one region's medium (`RegionalMedium`, a create-only object bucket): the header under its digest, the state under its root and each closure under its issuer and resulting mark.
`prepare` refuses a header whose state was not staged in that region, a read checks the state custody behind the header, and `settle` reclaims nothing because the material is immutable and content-addressed.
`FamilyHeads` is the family-head owner over the recovery witness: it founds a family at revision one with the genesis state and advances it by closures and retirements, staging the state in both regions before the compare.
`MaterialEvidence` is the production `CommittedEvidence`: committed state and closure intervals from its own region's material, so the partner reads them alone, and writer tenure from the `WriterTenures` port that the Logkeeper segment signer supplies.
A writer tenure is one Logkeeper segment, not one writer epoch: a roll, in place or by a fenced writer's self-seal, keeps the epoch (the head version the seal that began the tenure won) and opens a segment under a fresh segment key, so both halves of `WriterTenures` name the certified cut.
The source signs each certificate with the segment key Logkeeper lends as its `TenureSigner` (`Writer::tenure_signer`), a `logkeeper/tenure/v1` statement that never verifies as a batch seal or checkpoint, and certificates verify with `Signed::verify_in_context` under that context.
Before signing, `ResidentTenures` (`rtdb-cell` `region_recovery/source.rs`) checks that this node holds the database's seat at exactly the certified epoch, takes the seat's `TenureEvidence` (segment header, writer binding and the members' signed positions, `Seat::tenure`) and records it in the recovery witness under the cut (`KeeperTenures::record`, `rtdb-keys` `witness/tenure.rs`).
`KeeperTenures` is the reading half: it verifies the recorded evidence under the source Cell's trust anchors and replication policy on every read and returns the segment's key with the interval from its base to the highest position a quorum of its members signed, so a partner checks the certificate from its surviving witness replica alone.
A cut whose writer already rolled to a later segment gets no signer; the next barrier certifies a cut of the current segment.
Bucketed recovery prepares a certificate from the exact family revision, checked base and ordered suffix.
The image format has one owner, `rtdb-dr-recovery` `family_head/recovery/image.rs`: a base of the plaintext catalog closure at one applied keeper position, with its logical cut and reflected retirement effects, and suffix objects of committed batches over contiguous keeper positions, all canonical CBOR under the bucket's outer AEAD.
The base also carries the framed catalog publication its root names and the source's birth facts (`ImageBirth`: lineage policy and tenant access with its `ExplicitCeilings`), authenticated by the base digest in the signed inventory.
A replacement inherits them only from the checked image: `ImageBirth::rebased` renames each stable assigned key into the replacement Cell's realm with exactly its rights, while a source local account keeps its realm and admits no one in the new Cell.
A selector that already names the replacement Cell admitted no one at the source, so it is dropped with its ceiling (`rtdb_domain` `tenant/renaming.rs`, Verus `audience_renaming`), and an audience left empty is closed.
`prepare_image_shipment` seals one capture under a fresh attempt scope and prepares its certificate through `prepare_shipment`.
A database's certificate is signed by the writer tenure holding its cut, so only the node holding that database's writer seat captures, seals and publishes it: `HeldImages` (`rtdb-cell` `lifecycle/region_recovery/shipping.rs`), on every serving node of a shipping Cell, is the caller.
It ships one database of a witnessed barrier at exactly its barrier cut, through `WriterImageSource`, only when the Cell's designated recovery node asks (`peer::Request::ShipRecoveryImage`, which a node admits only from a member of the designated pool), and refuses before writing anything when it holds no seat at the barrier's writer epoch.
The designated node's `ImageShipper` coordinates each pass: it reserves a witness barrier, asks the holder of every barrier database to ship it (`PeerImageHolders`, which finds the holder from the database's route and `Hot` head through `HomeRoute::peer_of`), confirms each returned cut by reading its certificate back from both regions under the tenure the witness recorded for it (`confirm_shipped_cut`), then publishes the Cell manifest.
A database whose seat moved during the pass is refused by every node, so it keeps the cut it had and the next barrier certifies it under its new writer; no node ever signs for a seat it does not hold.
A serving database without a commit since its cut in the newest point gets no new image (`confirm_unchanged_cut`): the node asks no holder and certifies that cut again.
It makes a new image when the bucket of the old one no longer covers the census time, when the family head moved, or when a region does not give the certificate back.
The check reads the certificate and not the objects it names, so an object lost from a region is noticed only with the next image.
A new image goes into the bucket of the census time, so a database that is never written to keeps a live image.
Its period must satisfy `2 · period < window − width` for every certified bucket, so the newest coverage stays live between passes.
`RecoveryBuckets` (`region_recovery/buckets.rs`) owns the buckets those passes certify into and is the witness's only `register_bucket`, `advance_floor` and `close_bucket` caller.
A database's buckets of one class follow each other every class width (`rtdb-dr-recovery` `family_head::recovery::buckets::BucketSchedule`): epoch `e` covers witnessed times `[(e − 1) · width, e · width)` and expires one window after its start.
Each bucket owns three generations in the domain's key home, one per region of the sorted pair and one escrow, in a generation space of its own per database, disjoint from the token-key series; epoch `e` owns the dense numbers `3e − 2`, `3e − 1` and `3e`.
Each pass, for every database of the barrier census, creates the generations of the bucket covering the pass's keeper round and of its successor through `BucketGenerations` and registers both with the class window and the database's restorable floor, so a capture at a width boundary always finds a live bucket.
It raises each live bucket's floor to the head annex's restorable floor as the writer raises it, so no certificate offers a cut below retained history.
The floor is a version of the database's own line, and a cut is held to it by its covered version, never by its log position.
A bucket whose fixed expiry the pass's keeper round lies wholly at or past has its three generations tombstoned in both key buckets and is then closed in the witness, so a retried pass finishes an interrupted destruction and a closed epoch never returns.
The expiry is the only reason to keep these keys, and no head carries another one: a key seals images of one bucket alone, and no reader is admitted past the expiry. A legal hold keeps the log and the files of its database, never an image.
So the pass ends expired buckets beside its look at the databases, and a head or a pool without an answer holds up only its own databases. Keys that are still there one day after their expiry raise an incident (`region_recovery/bucket_run.rs`, `verification/verus/bucket_run`).
The Cell destroys its own buckets. After the loss of its region nobody does, and the copy of these keys in the other region stays.
The lifecycle runs more often than once per width, and its construction refuses a shipper period that breaks the cadence rule.
`WitnessBarriers` (`region_recovery/barrier.rs`) is the production `BarrierReservation` and the witness's only `reserve_barrier` caller.
Its census is every database with a birth record in the Cell (`ControlRecords::named_databases`), whatever pool serves it, so the Cell catalog's root database in the Cell pool is certified beside the installation databases; a database whose head has ended leaves the census.
A birth record without a route stays out of the census only when a read of its create-only head slot, in the pool of the birth, finds it empty or fenced. Then nothing was born under it.
Any other database with a birth record and no route refuses the census by name with `rtdb/uncertified-coverage`, since the birth record alone proves neither an empty committed history nor a keeper-authenticated writer tenure.
An enrolled routed database parks by stopping admission, settling and flushing its writer, and cutting the exact final root while the writer still holds its tenure.
The park exports that root's durable catalog closure as a complete base with an empty suffix.
It records the keeper's tenure evidence and signs, seals and publishes that base in both regions before fencing.
A certification failure before the fence leaves the writer available to retry the park.
The witness binds the publication to the database, sealed segment, exact root digest and physical position, and keeps the family head that its certificate names.
A candidate from an interrupted park is selectable only when a checked Cold checkpoint matches those coordinates.
The census pins that exact publication in the barrier while its bucket is eligible, and the coordinator confirms both copies under the original tenure.
A wake changes the head to Hot, which removes the previous park from future censuses, and the next park binds the new segment and root.
Park publications live under `<root>/<cell>/park` while serving shipments have their own barrier prefixes.
The manifest binds the common Cell history root, and the declared-loss session admits only the selected database certificate's parent prefix.
When the successor bucket becomes current, or the family head is no longer the one that the certificate names, the designated node asks a member of the routed pool to wake the exact Cold version and run a certified park under the same lifecycle turn.
The new writer appends a beacon if its segment is empty, giving its own tenure a committed record at the final cut even when the last logical write time predates the new bucket.
The signed bucket time is the floor of a keeper round at the park capture and preserves the actual recorded cut time separately.
A routed Cold head with no matching eligible certificate takes the same refresh path.
If a refresh fails, the census rereads the routed head and may reuse an eligible certificate only when the head is still Cold at a matching checkpoint.
Each serving database enters at its committed cut from durable state (`DatabaseOpener::committed_cut`), read through its log in the pool its route names (`CellDatabaseLogs`), so the holder's export at that cut reaches it exactly under the same writer epoch, and the witness numbers the barrier, so every later barrier advances the current publication.
`RecoveryBuckets` reads each database's head the same way.
After the Cell manifest commits, the shipper records each database's cut as its family's newest publication for its writer generation (`record_publication` through the `PublicationJournal` port), which the surviving-certificate read selects.
`ImportedHistory` and `RegionalReplacementInstaller` refuse only an immutable lineage: a Cell-pool mutable database, such as the catalog root Control imports before the installation databases, is born and admitted like any other data database.
`RegionalCustody` (`rtdb-dr-recovery` `family_head/recovery/custody.rs`) is the production `RecoveryCustody`: one create-only medium per region, the serving region's in the deployment's `recoveryShipping.servingBucket` and the recovery region's in the history bucket, with each shipment registered in both before any copy.
The witness capture binding opens the founder's family head, the live bucket and the committed marks and retirements at that revision.
A serving capture uses the census time of its barrier for bucket selection and borrows its signer through `ResidentTenures`.
A park capture receives the current keeper tenure directly from the writer's park operation.
Each Cell has one designated recovery node: the one node of the pool that terraform names `recovery_node.pool`, pinned to exactly one task that stops before its successor starts.
Every process's cloud document names `recoveryShipping`, whose `pool` names that pool, and every node role of the Cell reaches the serving-region recovery bucket, since each holder seals its own databases there.
`SourceRecovery` (`region_recovery/assembly.rs`) assembles the coordinating shipper and the bucket lifecycle; deploy opens its ports on that node alone (`ShippingRole::Designated`), only behind an open `RecoveryActivation`, and the host spawns it beside the node's databases.
Every node, the designated one included, assembles its `HeldImages` over its own pool log, databases and writer tenures.
Their writer tenures are `ResidentTenures`: `KeeperTenures` reads the keepers' tenure evidence from the witness under this Cell's keeper trust anchors, and the host lends a signer only for a seat this node's `Residency` holds at the certified epoch.
In a partner Cell the same node holds `PartnerRecovery` (`region_recovery/partner.rs`), the storage half of a regional import.
Deploy opens its declared-loss source over the source Cell's media in this region alone: the source witness replica, `KeeperTenures` under the source Cell's trust anchors (`recoveryPartner.sourceTrustPem`, which keeps the source's former CAs), its family material in its history bucket, and `ReplicaRecoveryKeys` over its key-home replica bucket and the source domain key's replica, which Logkeeper's `AwsKms` opens on that one key ARN.
The host adds this Cell's unit store, fork families' key home and `ImportedRoots`, the pool's replacement storage plane.
Control dials the node over the authenticated peer channel (`peer::Request::PartnerRecovery`), which a node admits only from its own Cell's Control: the node reads and verifies the surviving certificate and returns its report, and bears a replacement by opening the source, admitting the restore and running `ReplacementPlane` (lineage adoption, `inherit_birth`, `ReplacementRoot::bear`).
Control keeps what only it may write: the loss fence, the `RegionImports` claims, the `ImportedHistory` birth record and inherited founder entry, the signed birth receipt and the admission.
`ReplicaRecoveryKeys` is the partner's `RecoveryKeys` for a lost source domain, and `ReplicaRecoveryKeys::open` is the one place that opens the source's key replica bucket. It takes the domain once, so its two readers cannot be of different ones. `RegionalGenerations` reads the bucket generations from the recovery region's key bucket under the domain key's regional replica, and `ReplicaLineageKeys` reads the source lineage key through Logkeeper's `keyhome::RecoveryReplica`, which opens the key-home replica bucket alone and refuses an acknowledged retirement, so neither needs the lost primary bucket.
`WriterImageSource` (`region_recovery/source.rs`) is the production `ImageSource`: it takes the closure and suffix from the writer's durable `export_image` and the birth facts from this Cell's Control birth record, and the witness-backed `CaptureBinding` port supplies the family revision, live bucket, writer tenure signer and retirement effects.
The certificate's object prefix contains its full signed inventory for that database cut.
Preparation and opening check the same prefix before the objects can be copied or restored.
Both verify the checked image's database, keeper position and cut time, then replay the committed closure intervals from the first of each issuer.
The checked image supplies the logical history version independently of the keeper position.
A retirement at any checked revision requires coverage in the original certified basis.
Each listed object has create-only readback in both registered regions, each opening under its own region's generation to the inventoried plaintext, and the certificate is written last.
The signer reopens eligibility after the covered object readbacks.
After the partner reads back the certificate, the publisher reopens the live bucket against the destruction journal, fixed expiry and signed restorable floor before reporting the cut.
The writer key must match a keeper-authenticated tenure containing the certified cut.
Before restore exposure, the recovery protocol opens the certified revision from the witness, confirms a fresh quorum tip and checks every closure chain against committed state.
Exposure compares that same family revision and the live bucket authority.

## Embedded single-writer storage

A host opens a standalone database as [`EmbeddedDatabase`](embedded.md), which owns the clock, the log and its maintenance.
The passive owner below it is [rtdb-typed-memory](../../rust/crates/typed-memory/src/durable.rs).
The [standalone example](../../rust/crates/typed-memory/examples/local.rs) creates a table, checkpoints it, writes a row, reopens and reads its changes without a server.
Use `LocalDatabase::memory` for volatile use.
For durable databases and families pass `rtdb_embedded::Directory::new(path)` to `create` once under an existing parent, then to `open` with the same identity and secret key.
After an interrupted `create`, `Directory::present` is false and the same `create` starts again.
The caller supplies the principal, visibility and time and keeps the key outside the directory.
Call `witness_time` before admitting physically bounded retry keys and advance it explicitly as physical time passes.
The database folds that lower bound monotonically across restarts.
Without a witness the supplied stamp is also the logical admission time.
A new submission and a replay use the same horizon rule.
Use `LocalDatabase::read` for observations that a later submission will present as guards.
It records the answer by default and syncs any issued handles before returning.
Use `read_with_options` with `AnswerWitness::Inline` or `Unasked` for reads that require no durable answer.
A detached `snapshot()` exposes the native query and change APIs. New handles recorded on that copy belong only to the copy.
Reclaim is explicit and shares the native retention and pin rules.
A rejected cursor acknowledgement leaves the original handle usable.
Call `fire_due_deadlines` on the writer with a witnessed lower bound to persist due slots, including firings at an unchanged head.
Mutating a detached snapshot never advances the live writer.
Use that snapshot to fork in memory. A live WAL view cannot add a child to its erasure ledger.
An outer storage error differs from a native refusal, which can itself have a durable receipt.

Use a trusted private directory on a filesystem with exclusive locks, atomic same-directory rename and working file and directory sync.
The [incremental writer](../../rust/crates/typed-memory/src/durable/writer.rs) authenticates each decision and any host metadata under its database, key and WAL sequence.
An ordinary submit stores the decided changes and collection evidence.
A retry with no new effect needs no write.
The WAL grows until explicit checkpoint.
Only the [checkpoint](../../rust/crates/typed-memory/src/durable/checkpoint.rs) writes a full retained image for a standalone database.
The standalone checkpoint format is `RTDBKPR1`.
The [embedded adapter](../../rust/crates/embedded/src/lib.rs) holds an exclusive lease on the cached database.
It binds the caller's identity and key to a local Logkeeper installation, whose keeper and register select the committed suffix.
A standalone database keeps one signed frame for each decision in [log segments](embedded.md#the-decision-log), and its image beside the log under a key of its own.
Recovery requires that the signed header, the sealed body and the step from the last decision agree, and verifies the replayed stamp before serving.
A retained opening applies `History::selection` to local and inherited restore intervals before comparing the cut with the floor.
An unfiltered child carries the full applicable chain, including through a second fork. Filtered history begins at birth.
The evidence retention rule keeps dense frames from the first retained nonzero cut and one cumulative predecessor for sparse evidence.
A live receipt can outlast its original frame. Expiry needs a witnessed lower bound and a filtered birth inherits no receipts.

The embedded image formats are `RTDBTMEM` 18 for materialized snapshots and `RTDBTFUL` 19 for full snapshots.
Both images authenticate the root's writer discipline and the registered member's checkpoint at capture time. An unclaimed root can still join either kind of directory.
A registered root requires a registered writer even after a detached copy, checkpoint rotation or WAL replay.
Individual images carry no live directory lease. Rebinding requires the original discipline and a fresh lease.
Installation recovery requires a registered image. Independent recovery accepts standalone or unclaimed roots.
The engine rejects older directories and never upgrades them in place.
Checkpoint before dropping old WAL bytes and allow room for a second copy during recovery.
The images and the frames are encrypted. They retain old data until collection and checkpoint.
There is no protection against rollback of a directory, replicated durability, distributed family erasure, background expiry service or automatic failover.
A process that loses a barrier must reopen and retry with the same key.
After failed creation, inspect the directory before choosing a new one.

The standalone writer holds the decision log's answer guard through delivery of each live answer.
The embedded log takes the image lock in shared mode before checking the selected head and holds both locks through delivery.
Takeover and checkpoint retirement require the image lock exclusively, even if the session file disappears.
Turns that can publish release their admission guard before exclusive log work and reacquire it for delivery, including on cached retries, refusals and maintenance that made no changes.
The writer updates a caller's cursor pin only under that final guard.
If another writer has taken over at delivery, the operation fails even when a decision already reached storage.
The current tip and checkpoint scheduling advice also require a live writer.
The stopped writer's `unsettled()` remains available to recover the claim needed for settlement on a new opening.
Reopen and retry a submission with its original key.

Before answering from a detached cache, compare the selected cut with `LocalDatabase::guard_cut` on its original writer and keep the returned guard until copy-out finishes.
Drop it before opening or mutating the installation.
Use `LocalDatabase::current_cut` for a point observation without retaining the guard.
A replacement at the same position and time still invalidates the old writer.
The check confers no right to submit against a cached answer.

Use `LocalDatabase::erase_status` on a directory, or `DurableSession::erase_status` under the same writer lock as its database.
A detached snapshot can answer only for the memory roots it holds.
The writer freezes eligible positions in the restored checkpoint before replay, then rebuilds the remaining obligations from the recovered erase ledger.
Each installed erase adds one obligation for all its ids.
A checkpoint freezes the set already settled in memory and releases only those decisions after the keeper has retired the old image and covered suffix.
Pins released during copying and later decisions require another checkpoint.
Pass a clock callback to `open` and `checkpoint` that samples the same time domain as the erase deadlines.
RTDB samples it only after reaching the replacement barrier and syncs an authenticated stationary record with the eligible positions and sample.
A complete sample survives recovery and subsequent checkpoints.
A torn sample makes recovery date the discharge at its own barrier before serving.
The reported file dates use the later of memory settlement and this sample.
Clock accuracy remains the caller's responsibility.
This describes reachable database files, excluding copies kept by other applications, backups and physical device remnants.

A registered host supplies a private installation, its independent wrapping key, policy targets and a `Recovery` projection.
Use `Installation::create` once or `Installation::open` on restart, then `recover` with the host loader.
A registered journal has a distinct installation domain from a standalone database or family.
Logkeeper selects the checkpoint and recovers the complete consecutive suffix.
RTDB checks the database, checkpoint position, stamped decisions and ancestry while rebuilding the host projection.
Discard the entire candidate on a failed opening.

Each keeper operation names an installation, its registered storage incarnation, a decision ordinal or checkpoint prefix, and a digest.
A durable reply identifies the held operation.
A refusal precedes publication.
For `CommitError::Unknown`, reopen and call `settle` with the original expectation.
An expired receipt reports `Retired`.
Only the logical owner can answer older retries from its own evidence.
The local profile never infers declared loss from a failed read.
The deterministic simulator supplies file effects to Logkeeper's crash model and shares RTDB's journal and projection code.

Inside the writer lock, call `witness` with the clock lower bound before admission.
The first decision carries the clock effect, including retired receipt keys and any changed register.
Use `finish_reply` only for ungrouped turns. It settles the pending clock even on a refusal.
For a group, require successful `begin_group` before applying any turn.
Acquire a single-use token with `begin_reply` before each operation and use `flush` to settle its clock.
Pass that token and the provisional answer to `defer` under the writer lock before the next turn.
Another operation supersedes any token left unspent, even at the same sequence.
Every admitted result, including a recorded refusal or retry, needs the full WAL prefix that the responding turn observed.
Only the matching `GroupCompletion` from `end_group` can release the bound value, even across groups with identical sequences.
An already stopped writer rejects admission before work starts.
A failed barrier yields no completion. A lost waiter drops the reply and leaves the decision available for retry.
Give `DurableSession::submit` a `LocalSubmission` carrying the admitted order, decision time and authority.
The writer decides against a detached snapshot and retains exclusive ownership of the record and proposal.
Only a positioned decision calls the host projection for a retention policy and opaque metadata.
A failed projection publishes neither the proposal nor a receipt.
An armed pin settled by a stationary refusal publishes its register effect under the same writer.
The installed decision supplies the live answer through the same decoder used at recovery.
A `Transition` identifies the preceding and installed timed cuts and the WAL sequence, including stationary entries and publication repairs.
A `Submission` binds the record to the installed answer, including its log, timestamp, fingerprint and erase disposition.
Use `MemoryDatabase::recorded_cut` before signing an old receipt. The host still checks retained headers and signer identity.
The record exposes the exact submitted custody cover, including an observed zero, for projecting host metadata.
The submission, any intervening clock update and its effective collection cut and clamp share one WAL entry.
Use `register` for explicit pin and cursor operations, `fire` for deadline slots and `collect` for explicit collection.
For recorded reads use `DurableSession::read_with_options` outside a group.
A shared journal view accepts inline or unasked witnesses only.
The writer stages a complete batch of answer bodies and dependencies, installs it through the recovery decoder and syncs before releasing the page.
An interrupted response can leave the authenticated record recoverable. A failed barrier stops the writer.
Protect answer bodies and fused inputs like a snapshot.
A changed register costs one bounded register image and includes end-of-commit acknowledgements.
Full and materialized snapshots use version 14 and preserve live grants through their warning interval.

Both profiles publish a checkpoint through an exact prefix.
Before accepting each decision, [admission](embedded.md) counts the prospective full image against the keeper object limit.
Installed writers charge the host projection as well as native state.
The host holds an installed session's answer guard during delivery and rechecks the answer epoch after a queue wait.
Use `checkpoint_due` to poll decision count and physical erase obligations.
Offer a witnessed lower bound to `advance_retention` in a separate maintenance turn to enforce an age window.
An idle probe with no collection leaves the live clock and journal unchanged.
For a registered installation, call `prepare_rotation` on an idle writer.
Copy the host projection for the entire captured interval and call `Rotation::encode` outside the writer turn.
The detached copy holds no publication authority.
Always call `finish_rotation` under the lock, including after an abandoned copy.
Only the matching writer may publish the captured prefix.
Logkeeper retains all decisions added during encoding and retires only covered records and retry receipts.
An oversized checkpoint is refused before publication and leaves the prior root and suffix intact.
A failed keeper publication stops the writer until reopen.
The hosted database shares the typed judge and retention semantics and uses its own replicated storage.

## Quiescent in-memory family images

The native directory keeps the retry identity and preparation time through attachment.
A closed keyed order retains its disposition and, for expiry, the decisive clock reading.
Reopening rebuilds the key index and pending timers and rejects conflicting or premature decisions.
The host matches installation terms, including name and audience, against its own receipt.
Use `Families::replay_fork` to read native standing from the very same publication.

`Families::export_full_snapshot_bytes` uses `RTDBFAMS` 15 to capture the complete live directory, including sealed members, under the caller's exclusive access.
It writes the directory once, each root's full erasure ledger once, and each live member's full retained history once.
A directory binds each member to its live opening. A matching id, ledger contents and head cannot substitute for that binding.
Use `Families::fork_members` to obtain a new directory together with its detached members. A metadata clone has no authority over engines.
The directory owns the exact timed parent cut of each fork and copy kept by Restore.
A kept copy inherits the prior head, even when Restore rewinds the writer.
Use `Families::restore` and `Families::drop_member` for standalone directories.
Raw restores and drops require a standalone engine without a live directory lease.
For `ManagedFamilies`, keep the host's suspension and resume receipts in a
[writer register](../../rust/crates/typed-memory/src/memory/family/register.rs).
A new member starts at serving epoch one. Each registered image records its
epoch, suspension status and a commitment to its receipt state. Receipt
serialization must be stable across machines and reopenings.
After opening the directory, use `WriterRegister::bind` once for each live member.
A copy or decode preserves the checkpoint and loses the live link. Even a
byte-identical register cannot displace an existing binding. A different
opening of the same bytes gets a separate membership and register version.

Lend the authoritative engine and writer register together through `LifecycleWriter::from_standing`.
The host authenticates the order, supplies creation custody and compares its own whole suspension receipt.
RTDB checks the database, ordered epoch and held register under that loan.
Suspend and Resume require the published member of that directory.
They compare the requested database, position and optional time with the engine's own head under the writer borrow.
An inherited erase can put that head beyond the held fence.
A mismatch leaves the register and its grants unchanged.
`restore_registered` publishes a fresh serving epoch with a rewind. A copy at the head preserves the suspension, even at the last epoch.
`drop_registered` checks the disposal statement against the recorded parent and the fence taken from the register.
A hold read on the target must reach that fence. The standalone custody exemption and parent retirement do not imply a hold read.
`fork_registered` takes the same active loan as a seal. Settling an existing reservation keeps its separate authority.
The embedding publishes the receipt state alongside the directory and host evidence.
RTDB checks the binding and rotates it on suspension, resume and rewind. The
host remains responsible for the truth of a receipt at issuance. A checkpoint
does not establish that the backing medium returned the newest generation.
Invalidating a failed journal handle creates no retirement record.
The host uses `Families::listed_under` for family walks.
The directory records the optional feed key at Create or Fork and computes the filter commitment from the actual selection and child key.
Attach preserves these facts.
Split checks the source and filter commitment against each live child.
Retirement drops the filter commitment, pending timer and token key.
The birth kind, source and feed identity remain on the retirement record so recovery can check replay receipts against the original birth.
The directory records each live route as direct, reserved or attached.
Roots and retained restore copies are direct.
`Families::fork` returns the engine for private preparation and linked erasure settlement.
The host checks `Families::published` before ordinary opens and calls `Families::attach_fork_at` in the same publication as its matched attachment receipt.
A reserved member cannot submit, control, restore or fork through the family directory.
The directory retains each retired identity permanently.
A retired member names its lineage and contributes one birth and one root revision.
An identity fenced before birth has no lineage, revision or erasure obligations.
Both kinds prevent root registration, fork, restore and direct birth from reusing the identity.
The host records its order in the same publication as the native fence from `Families::discard_fork` or `Families::expire_fork`.
The host matches the retry key and request, then supplies any live birth and the current child engine to `Families::replay_fork` under the same family borrow.
The directory retains each key across attachment and retirement, including an ordinary drop.
Use `Families::fork_admission` to read preparation and admitted time together.
Only pending preparations schedule a timer.
Only a fresh identity without a receipt can answer no decision.
An exact expiry or discard replays its own disposition.
A terminal seal or retirement defeats any retained birth receipt and spends the identity for every other key.
An active descendant can keep its inherited row identity after the root retires because the image wraps the lineage subkey under the oldest surviving member's token key.
The image includes a separate authenticator for every live database, each covering the entire directory and all member images.
The owner protects the plaintext bytes and supplies the exact live token key map to `Families::from_full_snapshot_bytes`.
The decoder verifies the roster and authenticators before parsing the directory.
It reconstructs shared histories, pending purge leases, masks, and settlement positions before returning a directory and its databases together.
A second opening has its own histories and ledgers.
An independent database still has a separate full snapshot format and the incremental local WAL remains a single-database medium.

## Local durable families

`rtdb_typed_memory::durable::LocalFamily` owns one directory lock and one passive journal writer.
The [standalone example](../../rust/crates/typed-memory/examples/durable_family.rs) creates a root and a branch, commits an application receipt, and reopens both in one transaction history.
Read the committed image with `LocalFamily::observe` when no answer handle needs retention.
It inspects a detached copy without publishing a generation.
A standalone transaction uses `FamilyState::create_root`, `fork`, `restore`, `retire`, `submit`, `reclaim` and `progress`.
These operations keep the member roster and the family's intake positions together.
`reclaim_window` asks the engine to select the target under a retention policy before applying the ordinary holds and family clamps.
Under the host's exclusive lock, obtain a `WritePermit` from the member's
active register and pass it to `transact_registered` or `control_registered`.
The native transaction checks the member before routing the retry and checks
the authority again at fresh execution. An admitted retained answer needs
no new decision position. A control grant ends with its callback.
For a stationary deadline firing, `firing_permit` checks the published member
and scopes `fire_registered` to that writer without reserving a head change.
A suspended reader may inspect pending slots without firing them. Inherited
settlement has separate authority and cannot submit an application order.
The unregistered `transact` and `control` entry points belong to standalone families.
Returning an error discards the detached candidate.
An application that has ordered a refusal or a lost response must commit the decision and return that response as a value.
Independent snapshots carry no live leases into the writer.
The clock callbacks on `create`, `open` and `transaction` supply post-publication witnesses.
Use `FamilyState::erase_status` inside the transaction for the durable status, which remains pending until publication.
Read the committed receipt through `LocalFamily::erase_status` after the transaction returns.
The underlying member's `MemoryDatabase::erase_status` covers memory only.
If the replacement settles new erases, RTDB appends their dates in a single authenticated receipt at the same logical generation.
A crash before the dates reach disk causes recovery to attach its own post-replacement witness.

Hosts already holding an exclusive directory lock over their in-memory objects use `FamilyDirectory` with that lock held through publication.
Pass the slot identity alongside each database so RTDB can reject mislabeled, repeated and missing members.
RTDB checks continuity of the intake, token keys, roots, births, cuts and retired identities before it publishes.
Capture opaque installation data as `FamilyMetadata` from the directory being changed, including any independently reusable evidence indexed by member and position.
The directory, each existing member and the projection must all carry the exact predecessor issued by this opening.
Detached snapshots retain that predecessor when a sibling commits, so a sequence of stationary edits still fences every stale copy.
New members start unbound.
Reopening issues fresh authority even when no logical transaction has occurred.
The standalone and hosted openings have separate key domains.
The checkpoint includes an empty membership directory after the last retirement so retries and retired identities survive.

The [family journal](../../rust/crates/typed-memory/src/durable/local/family/journal.rs) derives its wrapping key under `rtdb/typed-memory/durable-family/v17`.
One local keeper commits the family checkpoint, optional same-generation receipt and consecutive changes.
A new family opening takes over at a fresh physical generation even if the logical sequence is stationary.
Each family observation holds a shared Logkeeper directory lock from generation validation through copying the answer.
`LocalFamily::observe` holds it through the callback, which must never reopen or mutate the installation.
A delivered `snapshot` belongs to the caller and falls outside future local erasure.
Publication, retirement and takeover take the same lock exclusively.
Hosts release their answer guard before publication and reacquire it before delivering the result.
Superseded handles must reopen.
The [manifest](../../rust/crates/typed-memory/src/durable/local/family/manifest.rs) binds an ordered map of directory, member controls, immutable native cuts and host evidence to one digest.
A delta addresses one key, with a deletion represented separately from a present empty value.
The [delta codec](../../rust/crates/typed-memory/src/durable/local/family/delta.rs) copies exact spans from that key in the preceding generation and supplies literal changes.
Every typed change binds its kind, generation, predecessor and reconstructed image digest.
Logkeeper authenticates the scope and orders all records, including stationary receipts.
Opening checks the complete suffix against the selected image. A missing or divergent decision prevents serving.
The owner retries pending work once per lineage through `Families::recover_pending` and commits its projected effects before admitting clients.
Failures during publication fence the writer until the directory reopens.

A held family turn returns a `FamilyCommit` with its logical sequence and exact physical append.
`FamilyError::Append` distinguishes a refused write from an unresolved one and records whether the turn requires replacement.
`FamilyError::Maintenance` identifies the selected generation and retains the held append when a checkpoint, removal receipt or delivery fails during that turn.
A failed checkpoint after a full receipt also retains that receipt.
Never resubmit a held turn to finish maintenance.
Pass the expectation from `FamilyError::uncertain()` to `LocalFamily::open_and_settle` or the hosted directory's `open_and_settle`.
It reports the keeper's exact evidence after journal replay, before repair can retire it, even if a subsequent repair fails.
A retired receipt cannot establish exclusion. Physical settlement alone cannot release a lost application answer.

An explicit `checkpoint()` compacts the committed generation without publishing a new decision.
RTDB also compacts on a new erase, final settlement, retirement or before a suffix would exceed 64 turns or 64 MiB.
The keeper accepts a full replacement turn before retiring the preceding image and suffix.
A restart completes an interrupted trim before sampling the erase clock.
A crash during receipt publication leaves either an undated checkpoint that recovery can date or a committed receipt that recovery preserves.
All members share the same ordered log.

The encoded family including metadata is limited to 128 MiB.
Every full erase ledger reserves a fixed-width publication timestamp when it records an erase.
An undated slot stores a false flag and zero padding, so even at the limit the post-retirement receipt fits without sampling the clock early.
The [persistent radix tree](../../rust/crates/typed-memory/src/durable/local/family/manifest/tree.rs) splits at the first differing bit of each fixed-width record key.
Every node caches the record count, encoded extent and digest. A changed leaf replaces just its path to the root, with the same digest as rebuilding the checkpoint in sorted order.
A native member tracks inserts, replacements at the same position and forgotten cuts since the previous durable decision.
A detached candidate inherits that set privately. A new member contributes its complete history.
The host supplies evidence edits against the same predecessor. Omitting a key preserves it, while retirement removes the member's whole range.
The writer checks the retained interval by range counts and replays its changed keys against the old root before appending.
An ordinary turn still visits the roster and serializes the mutable controls and lineage ledger.
Unrelated immutable cuts and host evidence require no re-encoding, comparison or traversal.
Recovery validates the complete decoded state and marks any normalized entries for the next turn. Compaction writes all live records.
The writer caches the current image, and recovery and compaction need temporary space for multiple images.
Use small directories with trusted local locking, atomic same-directory replacement and durable file and directory synchronization.
Keep a random secret and unique nonzero scope outside each directory.
Authentication detects mix-ups, corruption and substitution across scopes, but cannot detect rollback to an older valid image of the same directory.
This mechanism provides no replication, external key rotation, recovery of external authority or secure removal of backups and old filesystem blocks.

## Embedded read evidence

The base [certificate judge](../../rust/crates/frame-evidence/src/certificate.rs)
checks the embedded database and position. The local writer's `admit_read`
also checks the exact retained stamp and opens an engine-issued cut token
under its private read key. The token binds the position and system time to
this database, including the genesis placeholder. It authenticates a cut.
It carries no proof of answer contents, remote replication or disk sync.

## Embedded byte values

An embedding can store bytes and opaque labels in binary columns on the
[local typed writer](../../rust/crates/typed-memory/examples/local.rs).
The host interprets the labels, projects authorized fields at the same cut,
and maps erasure subjects to native units. The typed writer owns recovery,
publication and unit closure for this schema like any other.

## Exporting retained relations

The [transition reader](../../rust/crates/typed-memory/src/durable/transitions.rs)
takes one to 256 explicit application table and place pairs. Every table must
be governed by place. It admits each page against the exact cut with only
the selected place visible. Row identity covers table, place, ID and the
start of the valid interval. Instant series and wall-clock expiry are excluded.

The baseline carries rows and definitions. The suffix carries both sides of
each change, schema replacements and every step with no visible edit.
Ordinary edits select affected addresses from the retained native changes.
Whole-table edits, large key sets, erasure and generation changes can require a
bounded comparison. Each call admits at most 4096 steps and 256 MiB in row
and key charges. A private predecessor binds the database, writer, durable
birth where available, ancestry, selection, system time, catalog and the units
that contributed to this projection. Removing a row does not remove a unit
already delivered. A closure outside the dependency set leaves the view valid.
The selected closures stay private. A subscriber sees only host-authorized handles.

`resume` distinguishes a current cut, changes, intersecting closures, collection,
source replacement and a bounded retry target. A zero-length retry means
one step cannot fit. Malformed history is an error. A durable single writer
can reconcile closures after collection under the same birth. Detached memory needs the retained predecessor.
A [published family](../../rust/crates/typed-memory/src/durable/local/family.rs)
checks the membership lease and the roster's key and cut before lending the
member. Its durable identity binds the keeper incarnation, scope, root, member
and birth. A checkpoint or takeover preserves that identity. A copied memory
image cannot supply it. `LocalFamily::observe_source`
holds a shared guard over the admitted member until publication returns.

A [portable derivation](../../rust/crates/derivation/src/checkpoint.rs)
checkpoints the predecessor with the opaque application image. Incremental
replacement requires the exact predecessor and retains its dependencies.
A host can reconcile an idle journal without decoding the image. Retirement
publishes a tombstone with the predecessor digest and observation position.
The [portable lifecycle](../../rust/crates/derivation/src/lifecycle.rs) owns a single
[inventory](../../rust/crates/derivation/src/custody.rs) that binds
the database, writer, source birth and each destination birth. A keeper
identifies an attachment. The custodian authenticates an external birth and
its authoritative head. A locator routes work and can move only with the
original destination and no unresolved attempt. An empty reservation is
dormant. Cancellation requires that exact unused destination under exclusive
custody. A missing file proves nothing.

Admit the publisher before entering the source guard. While holding current
release authority, record the operation, predecessor and proposed successor
before the conditional write. The publisher touches only the inventory and
destination during that callback. Reopen after uncertainty, exclude further
sends and observe the destination. Only the exact predecessor or the next
generation with the prepared digest can settle. A different head, skipped
generation or different birth leaves the obligation unresolved.

A linked erase invalidates coverage even at a stationary position. A live
acknowledgement never releases custody. Release requires the exact receipt
of a custodian-verified terminal outcome. RTDB persists a fair cursor and
up to 1 KiB of opaque progress per route. Failed and partial visits advance
the cursor without acknowledging coverage. The host sets the cadence and
budget. A typed rejection persists with the debt until the next accepted
visit. Within a source birth, closure membership grows monotonically.
A [closure index](../../rust/crates/derivation/src/closure.rs) binds a revision
to that lineage. A page inspects at most 256 dependencies and resumes
after the last examined ID even if none were closed.

For multi-object publication, persist Staging under the writer lock
before creating any object. Record only the absent object identities
in operation order, then prepare when all are durable. Every admitted
route reserves space for sixteen distinct 32-byte identities. A provider
can choose a smaller limit for its own format. A predecessor after
a stopped attempt requires durable abandonment and cleanup under the
same operation, including any temporary selection file. Only a cleaned
receipt permits reuse. A selected successor keeps ordinary publication
debt. A single atomic journal checkpoint can prepare directly.

The [embedded registry](../../rust/crates/typed-memory/src/durable/derivation.rs) holds the keeper lease, reads source coverage and checkpoints the same lifecycle state that a hosted custodian persists.
Both writers use private candidates and durably select the encoded inventory before acting on a transition.
An ambiguous inventory write requires reopening that inventory.
Keep its attempt ordinal even when no routes remain.
Reusing a proposal after cleanup consumes a fresh ordinal.
Each operation binds the source, destination, predecessor, successor and ordered list of exclusively owned objects.
Neither a repeated stage nor an atomic prepare can take over an unresolved operation.
For a selected staged head, authenticate its exact revision, finish its private staging and settle with the selected operation.

A published predecessor still owes live denials while its successor owes cleanup.
After a failed cleanup the next maintenance turn visits the live head if its coverage is outstanding.
An interrupted destruction persists the returned cursor and typed rejection together.
The live turn cannot release the destination while cleanup remains.
An abandoned operation keeps its own refusal, and cleaning it preserves the predecessor's progress and coverage.
Selection of a new head starts fresh live coverage.

A [journal source](../../rust/crates/derivation/src/checkpoint.rs) holds
publication authority across capture, checkpoint selection and synchronous
delivery. The portable journal checks the predecessor and proposal before
sending. If authority ends after the journal selects the image, retain
the exact physical expectation for settlement. A bare observation supplies
no such authority.

The fresh `RTDBIDX6` image admits at most 4096 routes of up to
16 KiB within 8 MiB including reserved room for progress and settlement.

The [simulated journal medium](../../rust/crates/local-log/src/sim_fs.rs) owns
inodes, torn WAL tails, rename and directory barriers and handle revocation.
A host can supply a writer lease and deterministic incarnation source to
the same journal used by standalone RTDB. Snapshot recording is test support.

## Opaque committed images

[Decision segments](../../rust/crates/typed-memory/src/durable/decisions.rs) use the native WAL frame, replay scanner, file barrier and stopped-writer state for hosts that already own a checkpoint envelope.
Immutable segments use the passive frame scanner. Mutable attachments publish only through the keeper journal.
The caller supplies the checkpoint digest and installs scratch state only after the entire scan succeeds.
Its callback can bind host authentication to the exact preceding commitment.
The relative position advances on every body, even when the image stays the same.
A sealed archive uses the same frames and requires complete consumption.
The optional difference codec uses the family copy-span representation before host encryption.
The encoded body starts with the little-endian 64-bit length of the opaque evidence, followed by that evidence and the image difference.
Both fields share one commitment, one barrier and one recovery result.
Each reconstructed image must fit the supplied limit and be smaller than 4 GiB minus one byte.
The stream provides neither authentication nor rollback protection against replacement of a whole file.
It confers no database identity, retention lease or hosted authority.


### Attachment admission and recovery

The [attachment journal](../../rust/crates/typed-memory/src/durable/decisions/attachment.rs) admits a decision only when the body and the next complete framed checkpoint each fit the keeper.
The host supplies the exact encoded size or an upper bound including all retained application material.
An uncertain append or replacement yields the original keeper expectation.
Reopen and replay before settling that expectation against the installation and incarnation.
Retired evidence leaves the physical outcome undecided.
Settlement never releases a logical reply.

## Instant-series value pages

The catalog page format separates the binary column of native series from the checkpoint visibility index.
The register retains signed starts, origins, acceptance and expiry, labels, units, zone maps and cut-stamped retractions.
A committed put through the checkpoint cut names its value by SHA-256 digest and unsigned length.
Later log puts and staged values carry their original binary bytes, including values that happen to look like references.
Slots retain the origin of their put when a floor packs them into a newer block.

Page format 39 puts one optional series root on the top page.
It authenticates a compressed binary radix tree over domain-separated SHA-256 addresses.
A block address includes the table, place, series identifier and creation version.
A feed address includes the version and original ordinal, even when an erase blanks the address in the edit.
The cut header, table registrations, table erase marks, commit times and value descriptors have independent addresses.
A descriptor names a digest, byte length, occurrence count and ordered list of immutable value pages.
Each page takes at most 256 KiB.
A large record splits into numbered parts under its own leaf.

The manifest owns the read floor and value cut.
Persistent ordered maps associate a revision identity with each series, block, inline extent and feed edit.
A projection shares those identities with its source and keeps only the projected payloads.
A mask change keeps the immutable inline extent.
Packing keeps the creation keys of unaffected blocks and erasure keeps the ordinals of unaffected edits.
Comparing the identity maps skips shared subtrees, including across retries and divergent descendants of an installed image.
The writer subtracts the old occurrences of changed extents and puts and adds their replacements.
Masked slots and superseded feed puts count independently.
A zero count removes the descriptor and its pages from the new root.

The writer partitions the sorted edits at each affected fork and copies only the paths back to the root.
An untouched child contributes its existing authenticated reference.
Removing a last sibling promotes the surviving subtree directly.
The path length has a 256-bit bound and is logarithmic in expectation.
Page names are allocated child first.
Inverse indexes by name select the publication interval for a retry, shift or rewrite against an older base.
A fork that needs a new page namespace localizes the inherited references.

A reader checks each page digest and the complete value length and digest before returning any bytes.
An instant-series reduction requests a prefix whose length it reads from the first page.
For multi-page values the catalog retains only the prefix and streams every page through the full value digest with one page of scratch.

Opening an image streams the authenticated metadata pages and rebuilds the start and evidence indexes without reading value pages.
It validates radix placement, history, block descriptors and occurrence counts independently of the writer.
A time seek checks the applicable mask and zone map and resolves custody and expiry before fetching a result.
Synchronous conflict replay uses commitments alone.

The installed catalog retains no serialized series nodes.
A charged open reserves page scratch through read admission and fetches each body from the page store.
Only unpublished pages and pages needed for an explicit republication stay buffered for the write.
The decoded visibility index, routing prefixes, references and directory remain resident for synchronous lookups.
Their size grows with retained metadata.
The series limit reserves space for these structures, including both routing directions, per-page references and a directory allowance per occurrence even when values deduplicate.
The deterministic reservation uses logical value lengths on both sides of the checkpoint.
The writer adjusts the series section charge by changed records and a cold opener recounts it.
