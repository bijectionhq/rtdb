# Storage subsystem

Spec: [storage.allium](../../spec/storage.allium) · Lean namespace: `RTDB.Storage` · Crates: `rtdb-blob`, `rtdb-seal`, `rtdb-keys`, `rtdb-unit-store`, `rtdb-read-tiers`, `rtdb-scratch`, `rtdb-store`, `rtdb-store-fs`, `rtdb-s3`, `rtdb-gcs`, `rtdb-azure`.

## Scope and invariants

`rtdb-blob` defines the provider-neutral `BlobStore`, `BlobRetirement`, `ProviderProfile`, and disjoint `UnitSpace`/`ImmutableSpace`/`RegisterSpace`/`RetirementHandle` spaces.
`rtdb-seal` implements pure `Frames` and `Record` AEAD sealing with domain-separated `KeySource` and AAD `Binding`; `rtdb-keys` owns `KeyService`, dense per-database `DatabaseKeys`, publication `UnitKeyrings`, and protected-read tokens.
`rtdb-unit-store` consumes `OpenedProvider`'s private `UnitSpace` to seal, publish immutably, verify digests on read (`read_object` and `observe_object`), and settle `UploadIntent`s.
`rtdb-read-tiers` owns the sealed-byte disk cache and peer read tiers with no keys or plaintext; `rtdb-scratch` owns always-sealed local spill storage.
A `UnitStore` opened with a disk cache keeps the sealed pages a scan reads of its units, so a merge or range scan reads a large unit in windows through the cache rather than spilling a second copy.
`rtdb-store` owns conditional directory registers: a `RegisterStore` holds one provider `RegisterSpace` (create-only `create`, tag-CAS `replace`, tagged delete), opened from a leaf provider (`rtdb-store-fs`, `rtdb-s3`, `rtdb-gcs`, `rtdb-azure`) wired only at Roots.

## Recovery region

A cell has one recovery region, a second AWS region beside its serving region.
Control chooses it when it creates the cell, from the cell's residency terms and a partner table keyed by region and residency regime, and refuses a cell with no partner in its regime (round 28 G1).
The choice never changes for the cell's life: moving it means a new cell and moves into it, because a key bucket cannot be replicated after the fact.
RTDB does not choose it and keeps no table of it: the cell module takes it as `recovery_region`, with an `aws.replica` provider configured for that region, and the cell passes nothing else for it.

### What is replicated, and by whom

Only the key home crosses regions.
Every key object the domain holds (publication keyrings, lineage keys and their KEKs, Logkeeper segment keys, token-key and due-signing generations) has a copy in the primary key bucket, in the serving region, and one in the replica key bucket, in the recovery region.
Both copies are under the domain's own multi-Region KMS key, whose replica the module creates in the recovery region; it is RTDB's key, and the only key the module replicates.
RTDB writes and destroys both copies itself: keyhome writes the primary first and then follows the secondary, `BucketKeyService` writes and tombstones both buckets, and the erase job follows each keyring it punctured into the recovery region (`rtdb_keys::recovery_copies::KeyringCopies`).
Both key buckets are unversioned, and their policies deny versioning, Object Lock and replication, so a tombstone or a puncture leaves no readable copy behind it.

Nothing else is replicated.
The data bucket, the registers bucket and Logkeeper's segments live in the serving region alone.
S3 replication is forbidden on every storage bucket, and every bucket policy denies enabling it: it requires versioning and does not carry a permanent version delete to the replica, so a purged row would stay readable under a live key in a region no erase reaches.
Any data copy RTDB adds for region loss must be written by RTDB itself into unversioned storage, with its purge returning only once every copy is purged.

No caller's KMS root is replicated.
A Bijection assignment, receipt or archive key stays in its own region: verifying durable evidence needs only public keys, which the caller's ledger keeps, and grant chains live five minutes at most.

### Erasure across regions

An erase is purged only when every copy in every region is gone (spec/erasure.allium, `PurgedOnlyOnceEveryRegionCovered`).
A pass records each keyring it is about to puncture before it swaps any, follows each recorded keyring into the recovery region, and records the set it found in step; until a pass has done so for every recorded keyring the erase answers pending, against its 30-day legal deadline.
A recovery region out of reach therefore shows as an overdue pending erase and a failing, paging pass, never as a receipt.
A generation `BucketKeyService` destroyed only in the serving region reads `Destroying`, and a series destruction destroys it again until both buckets hold its tombstone.

### What a rebuilt cell receives

A region loss is a Control-declared event; RTDB decides nothing about it.
A cell rebuilt in the recovery region is a new RTDB cell: it gets fresh registers, a fresh deployment and identity, fresh pool signers and fresh grant roots, and its callers mint fresh roots of their own.
It receives history, never keys (RG-673(2)): whatever Control restores into it arrives as history, which the new cell seals under its own keys.
Since RTDB replicates no data today, the lost serving region's databases come back only from history that survived outside it.
The lost cell's recovery key bucket and domain-key replica are not adopted by the new cell; they keep the lost cell's erasures exact (every purge and destruction reaches them) until the lost cell is retired.
