# Storage subsystem

Spec: [storage.allium](../../spec/storage.allium) · Lean namespace: `RTDB.Storage` · Crates: `rtdb-blob`, `rtdb-layout`, `rtdb-seal`, `rtdb-keys`, `rtdb-unit-store`, `rtdb-read-tiers`, `rtdb-scratch`, `rtdb-store`, `rtdb-store-fs`, `rtdb-s3`.

## Scope and invariants

`rtdb-blob` defines the provider-neutral `BlobStore`, `BlobRetirement`, `ProviderProfile`, and disjoint `UnitSpace`/`ImmutableSpace`/`RegisterSpace`/`RetirementHandle` spaces.
A unit publisher supplies the pager to `UnitStore`.
`rtdb-format::ipc::pages` cuts Arrow IPC files on their own block boundaries.
`rtdb-seal::layout` supplies the fixed pager for opaque bytes and defines the layout consumed by the sealer.
`rtdb-seal` implements pure `Frames` and `Record` AEAD sealing with domain-separated `KeySource` and AAD `Binding`; `rtdb-keys` owns `KeyService`, dense per-database `DatabaseKeys`, publication `UnitKeyrings`, and protected-read tokens.
Sealed units carry a lineage, keyring and object locator followed by an RTDBF frame container.
The unit provides the frame's page and column keys and binds the locator and logical object name into chunk authentication.
The same frame codec seals and opens process-local scratch blocks.
`rtdb-unit-store` consumes `OpenedProvider`'s private `UnitSpace` to seal, publish immutably, verify digests on read (`read_object` and `observe_object`), and settle `UploadIntent`s.
`rtdb-read-tiers` owns the sealed-byte disk cache and peer read tiers with no keys or plaintext; `rtdb-scratch` owns always-sealed local spill storage.
A `UnitStore` opened with a disk cache keeps the sealed pages a scan reads of its units, so a merge or range scan reads a large unit in windows through the cache rather than spilling a second copy.
A dedicated blocking writer serializes region appends, whole-region second-chance eviction and durable tombstones.
The read tier serves memory-funded pending keeps directly and verifies only the CRC32 blocks a disk read covers.
A verified staged peer fill streams into the writer's active region with a bounded buffer.
`rtdb-store` owns conditional directory registers: a `RegisterStore` holds one provider `RegisterSpace` (create-only `create`, tag-CAS `replace`, tagged delete), opened from a leaf provider (`rtdb-store-fs`, `rtdb-s3`) wired only at Roots.
S3 data, register and key-bucket exchanges and KMS calls use the Smithy adapter in `rtdb-outbound`, with streaming bodies, the process's network port and pinned trust anchors for the exact granted HTTPS origins.
The checked-in cell IAM template grants fence recovery `ListBucket` at the `head/` census prefix and `GetObject` under that physical Logkeeper namespace.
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
For a held copy those keys come from the stored hold and exact-generation attachments, while the markers follow the copy's source cell.


The shared erase reader retains the admitted entry positions alongside each merged lineage mask.
An inherited text correction planner can open only the ledger entries after the previously reflected prefix through its captured upper entry.
The positions distinguish whole-subject marks and version-exact marks without interpreting the merged mask as a new erase.

An erase ledger entry (`rtdb_erase_ledger::erase_ledger::Entry`) names, beside the subjects and versions it masks, the units an erase by unit closed, each only by its domain-separated SHA-256 digest (`Entry.units`, the 32 bytes of `rtdb_value::unit_digest::UnitDigest`), so the store keeps no plaintext unit.
The root's entries are the fork family's one record of the closure: every family member's `ErasureReader` reads its chain's ledgers into `LineageErasures`, whose closed digests refuse a later write of the unit (spec/erasure.allium, `ErasedUnitsStayClosed`).
The entry is written and the masking mark raised past it before the erase is acknowledged, and a family member reads the chain's marks afresh before it decides a write.
Every member admits reads under the committed family mask through `admit_replica_read` and `FamilyClosure`, including before any local resolution (R52).
`LineageErasures` records the originating erases from the chain and the local resolutions recorded by the member's own ledger.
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

## Home and serving accounts

The cell home account owns one domain's registers, data objects, key buckets and KMS keys.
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
Both copies are under the domain's own multi-Region KMS key, whose replica the module creates in the recovery region; it is RTDB's key, and the only key the module replicates.
RTDB writes and destroys both copies itself: keyhome writes the primary first and then follows the secondary, and `BucketKeyService` writes and tombstones both buckets.
A keyhome operation succeeds only once the secondary holds the primary's revision of what it changed, or found already changed, so a retried puncture or retirement finishes a follow an earlier attempt left undone; RTDB writes no keyring into either bucket directly (`PoolLineageKms` writes the pool KEKs it wraps lineage keys under into both buckets itself).
`rtdb-keys` owns the publication keyrings and lineage secrets on the shared Logkeeper bucket port.
The deployment admits that port only for two distinct, never-versioned key buckets.
`Keyrings::settle` (through `UnitKeyrings::settle`) reads the primary, follows its revision into the secondary, and answers live or retired only once the secondary holds it; RTDB asks it wherever an answer depends on the recovery region's copy.
Both key buckets are unversioned, and their policies deny versioning, Object Lock and replication, so a tombstone or a puncture leaves no readable copy behind it.

No caller's KMS root is replicated.
A Bijection assignment, receipt or archive key stays in its own region: verifying durable evidence needs only public keys, which the caller's ledger keeps, and grant chains live five minutes at most.

### Recovery history storage

The cell provisions a dedicated unversioned history bucket in the recovery region, encrypted with the cell domain key's replica.
The bucket policy admits ordinary data access for the cell's node roles, including member nodes that meet the organization, OU and pool-tag predicates.
An admitted regional loss can declare one dedicated reader role and a literal covered prefix in the lost cell's history bucket.
The reader can get objects under that prefix until the grant expires.
The bucket denies listing, writes, reads outside the prefix and reads after expiry for that reader.
The replica domain key permits it to decrypt only through S3 for this bucket.
The key and history buckets deny enabling versioning and Object Lock.
Every storage bucket denies S3 replication because a permanent version delete would leave the replica readable.

RTDB ships fenced Logkeeper segments and registered catalog checkpoints to this bucket.
An erase that uses physical deletion must include all history copies before issuing a purge receipt.
A puncture must settle in both key homes before the replica can count as erased.
On the publishing side, the erase ledger enumerates the entry, table pages, bulk pages and scoped publisher pages of a closure.
The unit store ships their sealed bytes before publishing their keyring names, and the ledger advances the masking mark only after that publication succeeds.
Deletion of a shipped immutable object waits for its recovery name to be replaced with a byte-empty tombstone.
The tombstone holds the name for good, so an in-flight create cannot reintroduce the sealed bytes.
A seated writer ships the ciphertext of fenced predecessor segments through its authenticated keeper port.
It checks the complete ciphertext chain against the installed successor’s quorum fence, copies the chunks under their original keys and publishes the manifest after the last chunk settles.
The admitted drop journal settles the replica manifest and chunks before recording a completed drop.
Collection copies the catalog and its reachable immutable objects before it ships the registered checkpoint.
Each copied unit retains its original sealed bytes.
Hosted purge receipts include a Replica line once the regional key and deletion evidence settles.

The checkpoint and fenced-segment manifests authenticate their own contents.
The E2 coverage journal commits a Cell manifest after both regions read back the exact sealed v2 database certificates and their signed inventories.
The first region in the signed pair fixes the sealed certificate bytes by create-only publication.
A retry authenticates that durable winner against the same certificate body and copies its exact bytes to the partner before reporting coverage.
A witness barrier selects the complete database census and a dependency-closed vector of cuts.
The Cell manifest binds that barrier, the region pair and a common grant prefix with one certificate locator and digest per database.
The manifest link and its successor chain reach a fresh key-home issuer mark.
The checked recovery builder supplies the base image's own applied issuer marks, and admission matches them against the certificate before applying closure intervals.
The independent view supplies the current generation journal, restorable floors and witnessed time.
A missing or destroyed generation or an expired bucket refuses the entire manifest.

The serving and scope-confirmation replies can carry a database's covered position, Cell manifest digest and database certificate digest from that verified publication.
A reply without validated coverage leaves the outbound fence closed.
Ordinary commits can advance during replication lag, while effects with causes above the certified position await coverage.

### Erasure across regions

An erase is purged only when every copy in every region is gone (spec/erasure.allium, `PurgedOnlyOnceEveryRegionCovered`).
A pass records each keyring it is about to puncture before it swaps any, reads the punctures in its swap and audit, then settles each recorded keyring, and records the set once every one settled live or retired; until a pass has done so for every recorded keyring the erase answers pending, against its 30-day legal deadline.
A keyring that settles behind keeps the erase pending and fails the pass (`rtdb.multi/erase-recovery-behind`); a recorded keyring the primary does not hold fails it with `rtdb/unit-key-missing`, since a keyring is only ever retired and nothing then confirms the recovery copy gone.
A recovery region out of reach therefore shows as an overdue pending erase and a failing, paging pass, never as a receipt.
A keyring retirement still in flight leaves the recovery copy readable, and a fallback read may serve it, so an erase counts a retired keyring only once it settles retired, and collection keeps a retired keyring's record and fails its pass until it does.
A publication whose keyring create met a stored keyring (an earlier attempt that the recovery region did not acknowledge) settles it and seals under the stored keyring.
A generation `BucketKeyService` destroyed only in the serving region reads `Destroying`, and a series destruction destroys it again until both buckets hold its tombstone.

### What a rebuilt cell receives

A region loss is a Control-declared event; RTDB decides nothing about it.
A cell rebuilt in the recovery region is a new RTDB cell: it gets fresh registers, a fresh deployment and identity, fresh pool signers and fresh grant roots, and its callers mint fresh roots of their own.
It receives history, never keys (RG-673(2)): whatever Control restores into it arrives as history, which the new cell seals under its own keys.
`ReadCellRecovery` obtains the latest certificate and its live key-home view on the surviving Control operator connection.
`FenceRegionLoss` compares the admitted loss and the enrolled Cell-wide writer generation through the independent writer journal.
The committed receipt permanently retires the lost Cell's writer generation and binds the exact manifest and expiring partner reader.
Enrolled writers read the same authority before sending and before returning an acknowledgement.
A keeper acknowledgement received across a failed authority check has an indeterminate outcome.

`ReadSurvivingRecoveryCertificate` opens the selected manifest and settled loss fence on the replacement Cell's operator listener.
It checks the named database's sealed certificate and image through the partner-region reader and live key-home, then reopens the Cell witness.
It can return this checked observation after the source writer is fenced.
The response carries the sealed certificate and checked heads for that request on the authenticated operator connection.
Import independently reopens its evidence and registers exposure.
The operator read answers unavailable while E2 is disabled.

`ImportRegionLoss` takes the fence, certificate and exact source-to-replacement database mapping.
The reader grants only exact object reads under the manifest prefix in the partner bucket.
The family witness and committed tenure evidence come from independent key-home ports.
The family chain opener holds read ports for the independent witness and the partner material.
Before decrypting an object, the import checks the exact surviving bucket generation again.
Exposure registers the replacement's custody against the fresh family head, live bucket and settled loss.
The installation port seals the checked image under the replacement's own keys and durably binds its receipt to the replacement birth.
`DeclaredLossBirth` signs the selected loss and the exact database certificate, covered position and committed replacement birth digest.
The verifier needs an independently authenticated replacement signer and birth digest.
`OperatorRecovery::commissioned` assembles that lifecycle with `CertifiedImageBuilder` and `RegionalReplacementInstaller` (`rtdb-cell` `lifecycle/region_recovery/installer.rs`).
The installer refuses an image whose cut disagrees with the certified database cut, then claims the replacement and the source database's import in the `region-import` Control registers.
It bears the replacement through the `ReplacementHistory` data-plane port as the `SucceedsLoss` successor at the certified logical cut, signs the `DeclaredLossBirth` bound to the fenced generation, settles the import record and only then admits the replacement.
A retry returns the recorded receipt; a different fence or mapping for that source is refused as fenced.
An in-Cell loss succession authenticates its own birth with the existing signed Logkeeper birth frame.
The source Cell's recovery key bucket and domain-key replica continue to settle source erasures until retirement.

## Family-head commit protocol

`rtdb-keys` supplies the passive family-head protocol over a quorum witness port and two independent regional material ports.
The material ports prepare the candidate and keep its referenced content in custody while its compare can still win.
Fresh reads open only the digest selected by witness ReadIndex.
The regional header bytes use the existing commitment preimage. The passive protocol decodes that exact stored content against the witness-selected founder, scope, revision and digest.
Recovery certificate preparation and restore consume the exact bucket opening from the live authority.
The opening carries the immutable class window, the signed restorable floor and the witnessed time used to check expiry before regional object I/O.
An exact retry reads the original journal revision if the live head has advanced past it.
The hosted provider interfaces mount the recovery journal, scoped opener, writer enrollment and checked image installation independently.
Deploy selects the explicit disabled state pending the qualified witness, concrete regional media, destruction and exposure journal, and checked image installation.
The production activation remains closed until the owner completes the E2 qualification recorded in VERIFY-DEBT.

Bucketed recovery prepares a certificate from the exact family revision, checked base and ordered suffix.
The image format has one owner, `rtdb-keys` `family_head/recovery/image.rs`: a base of the plaintext catalog closure at one applied keeper position, with its logical cut, issuer marks and reflected retirement effects, and suffix objects of committed batches over contiguous keeper positions, all canonical CBOR under the bucket's outer AEAD.
The base also carries the framed catalog publication its root names and the source's birth facts (`ImageBirth`: class and tenant access with its `ExplicitCeilings`), authenticated by the base digest in the signed inventory.
A replacement inherits them only from the checked image: `ImageBirth::rebased` renames each stable assigned key into the replacement Cell's realm with exactly its rights, while a source local account keeps its realm and admits no one in the new Cell.
`prepare_image_shipment` seals one capture under a fresh attempt scope and prepares its certificate through `prepare_shipment`.
The source Cell's `ImageShipper` (`rtdb-cell` `lifecycle/region_recovery/shipping.rs`) is its caller: each pass reserves a witness barrier, captures every database at its barrier cut through the `ImageSource` port, ships and publishes each certificate, then publishes the Cell manifest.
Its period must satisfy `2 · period < window − width` for every certified bucket, so the newest coverage stays live between passes.
The certificate's object prefix contains its full signed inventory for that database cut.
Preparation and opening check the same prefix before the objects can be copied or restored.
Both verify the checked image's database, keeper position and cut time, then open its independently authenticated issuer marks and compare the committed closure intervals.
The checked image supplies the logical history version independently of the keeper position.
A retirement at any checked revision requires coverage in the original certified basis.
Each listed object has exact create-only readback in both registered regions, and the certificate is written last.
The signer reopens eligibility after the covered object readbacks.
After the partner reads back the certificate, the publisher reopens the live bucket against the destruction journal, fixed expiry and signed restorable floor before reporting the cut.
The writer key must match a keeper-authenticated tenure containing the certified cut.
Before restore exposure, the recovery protocol opens the certified revision from the witness, confirms a fresh quorum tip and checks every closure chain against committed state.
Exposure compares that same family revision and the live bucket authority.
