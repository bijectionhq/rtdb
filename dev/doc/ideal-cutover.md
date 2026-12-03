# IDEAL draft 4 erasure cutover

Status: adopted by the owner on 2026-12-03 as a hard cutover, with no backward compatibility.
Governing design: Logkeeper `endgame-ideal/IDEAL.md` draft 4, §1 (laws), §3–§7 and §12 (vocabulary).
The erasure boundary (`verification/kernel/6-erasure.md`) and `allium/rtdb-multi.allium` carry the settled behaviour; this file records progress.
Nothing in this programme has been built or run yet; every commit is marked unverified.

## Step 1: keyrings (§6.1)

### Landed

- `rust/crates/keyhome`, a standalone crate with no `rtdb_*` dependencies, so it can move into the Logkeeper workspace at M4.
- `KeyHome`: two unversioned buckets under `keys/<domain>/`; every write and tombstone is acknowledged only once both buckets acknowledge it.
- Nothing in the key home is deleted: a tombstone overwrites retired key material, and a tombstoned name refuses `Punctured` and is never created again.
- `LineageKeys`: one key per fork family, wrapped by `Kms` (`AwsKms` over AWS KMS, `MemoryKms` for tests), leased for at most `L_KEY` on a boot-time clock, with one unwrap per lineage at a time.
- `LineageKeys::lineage_secret`: a family-wide secret derived from the lineage key, for keyed iids.
- `Keyring`: a GGM cover over `(object, page)` leaves at 16 + 16 bits, successors and punctures, sealed under the lineage key; `Keyrings::update` merges from a fresh re-read.
- `PageKey::seal_key(salt)`: a key per sealing of a page, so counter nonces never repeat under one key.
- `KeyHomeEpochKeys`: the keepers' epoch keys, for logkeeper-04.
- `ObjectKey::new` refuses a first segment of `keys`, so no data-store path can name key material.

### Deleted

Nothing yet.

### Remains (step 1b)

- One keyring per publication: each flush `Publish` per table, each compaction output and each derived publication; catalog pages and roots get one per root, and erasure notices are sealed under the root's keyring until step 3.
- The writer assigns object ordinals in upload order and creates the keyring, create-only, before the first object it covers is uploaded.
- The keyring header records ordinal → object name, so `puncture_object` and GC find an object without listing.
- A page is the existing 64 KiB unit frame; a unit past 4 GiB is refused, and compaction bounds its outputs well below that.
- Unit format v2 behind the format floor: frames sealed under `seal_key` of their page key in place of the generation's unit key.
- Plaintext caches expire with the key lease they were decrypted under.
- Custody group keys move into the key home.
- Every `crypt::KeyService` and `BucketKeyService` caller switches to `keyhome`; `unit-keys/` and `UnitKeys` go.
- The ledger key stays on `KeyService` under the deletion gate until the reclamation ledger is deleted, so `KeyService` cannot be deleted before then.

## Step 2: footprints and successors

Not started.

## Step 3: notice machinery deleted

Not started.
A descendant must see an ancestor's erases and custody revocations by reference, made at any time before or after the fork.

## Step 4: puncture replaces generation destroy

Not started.

## Step 5: verified erasure

Not started.

## Step 6: family-wide erase

Not started.

## The Logkeeper log adapter

`rtdb_journal_logkeeper::log::logkeeper` implements RTDB's `Log` mirror as a pass-through to Logkeeper's r4 `LogApi` (`next::log`, pinned at Logkeeper `b14c9c1d`), which Logkeeper's `Log` implements.
It adds only the `DbRef` around a `DbId`, from the `{cell, pool}` a handle is bound to.
Segment geneses, ids, members, loss evidence and `Appended` are Logkeeper's own types, re-exported by the mirror, so a segment id is always the digest of Logkeeper's canonical genesis bytes.
`LogTier` hands out one handle per pool for the process's life, because Logkeeper's `Log` keeps the writer state of the segments its own seal installed.

Error mapping is one to one, with one exception.
A keeper's `Trimmed { floor }` names the highest trimmed position, and RTDB's names the first position a read still returns, so the adapter adds one.
An append to a segment the keepers expired is refused `Expired` and sets `needs_reseal`; the writer reads it as a fence and self-seals.
`drop_segment` refuses `NotFenced`, or `Needed { through }` while the head, its predecessor chain or the newest root's `through` still reaches the segment; the writer's epoch trim stops at the first `Needed`.
A failover's walk checks each predecessor end against the seal its writer signed (`log::continues`), and `MemoryLog` signs the seals it records.
`Log::feed` reads a change feed back through the segment chain and answers `Feed::History { floor }` below it.

The node wires it in `cell::LogkeeperLogs`:
- `--keepers <uuid>/<zone>/<fence-key>@<host:port>,...` names the keepers segments go on and the Ed25519 key each signs its fence replies under, in 64 hex digits, and the mTLS transport reaches them with the node certificate;
- the head registers live in the node's `--registers` store, under Logkeeper's `head/<pool>/<hh>/<db>` keys;
- `--q-cell-ms`, `--quota-bytes`, `--max-record-bytes` and `--journal` become the `LogLimits` every handle reports, and `--q-cell-ms` is also the writer silence `q` the keepers use;
- the certificate renewal hook installs a renewed chain into the keepers' transport.

`--max-batch-bytes` is gone: r4 bounds an append by its record count alone.
Keepers expire an empty segment after their `[segments].segment_expiry_secs` (six hours by default), which must be at least 60 · q.
A node cannot read the keepers' value, so the check is the keeper's own at startup and the cluster module's `logkeeper.segment_expiry_secs` validation.
Funded writes and timed Store appends refuse with `rtdb/cell-limits-unset` on a log that names no limits.
A node whose keeper transport presents a key digest other than its certificate's refuses to start with `rtdb.multi/writer-key-mismatch`, since it would not recognise the heads it wins.

The conformance tests in `log/logkeeper/tests.rs` run each lifecycle scenario against `MemoryLog` and against the adapter over Logkeeper's in-process keepers.
