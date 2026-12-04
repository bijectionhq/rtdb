# Boundary 6: erasure

Keys, the erase ledger, masking, the erase job, and what makes each stored copy of an erased entity unreadable.
2026-12-04, read at `8a62913216` (`rtdb-phase3`), read only; nothing was built or run.
IDEAL is `endgame-ideal/IDEAL.md` §0.1, §4, §5, §6, §10, §11; the code and the Allium specs are the source of truth, and each place they part from IDEAL carries a **Divergence** line.

Crate paths drop `rust/crates/`.
`keyhome/…` and `contract/…` are in the Logkeeper repository at the revision `rust/Cargo.toml` names (`8b0f5fa`).
The specs are `allium/rtdb-multi.allium` (cited **M**, by invariant), `dev/doc/gc.allium` (**GC**), `dev/doc/db.allium` and `dev/doc/fts.allium` (**FTS**).
Laws are **ER-n** (§6); they replace the ER-n of the previous version of this file.

---

## 1. Keys

| Key | Home | Read by | Deleted when | Code |
| --- | --- | --- | --- | --- |
| Pool KEK | `keys/<domain>/kek/<pool>`, wrapped by KMS | segment-key client, cached per node | never by erasure | `keyhome/src/segment.rs` (`SegmentKeys`) |
| `K_S`, one per log segment | `keys/<domain>/db/<db>/seg/<segment>`, create-only, under the pool KEK, recording the head version its genesis CAS expected | log client (`read`, `feed`, recovery), cached ≤ `L_KEY` | the segment is dropped under a covering checkpoint | `keyhome/src/segment.rs`, `logkeeper/src/log.rs` (`LogApi::drop_segment`, and Logkeeper's own orphan collection over the database's prefix) |
| Lineage key, one per fork family | key home, wrapped by KMS, named by the family's founder | `LineageSecrets`, cached ≤ `L_KEY` | the family's last member is disposed | `keyhome/src/lineage.rs`, `db/src/domain/lineage_secrets.rs` |
| Lineage secret | derived from the lineage key, never stored | `LineageKeys` | with the lineage key | `keyhome/src/lineage.rs` (`lineage_secret`), `types/src/id.rs` (`LineageKeys`) |
| Keyring, one per publication | key home, under the family's lineage, sealed by the lineage key | `UnitKeyrings`, leased ≤ `L_KEY` | retired once every object it names is gone | `keyhome/src/keyring.rs`, `storage/src/sealing/keyrings.rs` |
| Page key, chunk key | derived from a keyring leaf, never stored | the unit store | its leaf is punctured | `keyhome/src/page.rs` (`PageKey`, `chunk_key`) |
| Custody group key | `lineage/<lineage>/custody/<origin>/<group>`, sealed by the lineage key | readers of the family's custody groups | the origin database revokes the group (tombstone) | `keyhome/src/custody.rs`, `db/src/domain/lineage_secrets.rs` (`FamilyCustody`) |

`L_KEY` is 30 s (`keyhome/src/lib.rs`, `contract/src/segment_keys.rs`), checked on the boot-time clock before every use (`keyhome/src/clock.rs`, `BootClock`).
It bounds only when a deletion or puncture is final on every node; no read's correctness depends on it.

### 1.1 Segment keys

At genesis the sealer writes a fresh `K_S` create-only, wrapped under the pool KEK with AAD binding `(pool, db, segment, expected)` (envelope v2), so no KMS call is made per segment (`keyhome/src/segment.rs`).
RTDB hands the log plaintext records and never holds a log key; the log client seals each payload under `K_S` (`logkeeper/src/log.rs`, module doc).
The writer rolls to a new segment within `D_SEG` (24 h) of its genesis and before `MAX_SEGMENT_RECORDS` (2^30) records (`contract/src/segment_keys.rs`; `LogApi::needs_reseal` in `logkeeper/src/log.rs`).
`drop_segment` deletes `K_S`, then asks the keepers to drop the bytes; it is refused unless the segment is fenced, the head does not name it, and the coverage checkpoint's `through` reaches the segment's end (`check_drop`, error `Needed`).
Deletion tombstones the key in both key-home buckets (`SegmentKeys::delete_segment_key`); a later read of the segment refuses `LogError::Punctured`.
A `K_S` whose genesis attempt lost its CAS is an orphan; Logkeeper deletes it after a winning CAS by listing that database's prefix alone (SCALE-v1 S4, KS-ORPHAN-v1), and RTDB never calls that collection.
After a roll the writer cuts a root if no checkpoint covers the rolled segment (`db/src/multi/flush.rs`, `cover_rolled`), then drops every covered segment (`drop_covered_segments`, `db/src/db_log.rs` `drop_covered`).
So a log copy of an erased entity is unreadable within `D_SEG` + flush + drop + `L_KEY`, with no further write and no park.
Keepers store ciphertext only, so bytes a keeper missed the drop for are noise once `K_S` is gone.

### 1.2 Lineage key and lineage secret

A fork family is named by its founder, the database its birth records lead to (`db/src/domain/lineage_secrets.rs`, module doc).
Every fork, restore and loss successor of a family seals under the founder's lineage, so a child reads what it inherits under the same keys (M `DatabaseReadsOnlyItsForkFamily`).
A unit whose header names another family's keyring refuses `rtdb/foreign-keyring` before its keyring is leased.
Entity ids are keyed: the lineage secret derives `LineageKeys`, the key behind iids, value-statistics seeds and object names (`types/src/id.rs`).
An erase ledger entry names subjects by keyed iid, never by id, and every descendant derives the same iids (M `DeregisteredRootsAreGone`).
The lineage key is deleted only once the family's last member is disposed and every birth record is gone (`KeyHomeLineageSecrets::destroy`, GC `DisposalPass`).
`keyhome` writes a create-only `destroyed` marker first and refuses any later create of the lineage, so a delayed create cannot bring the key back (`keyhome/src/lineage.rs`, `LineageSecrets::delete`).

### 1.3 Keyrings, page keys and chunk keys

`PublicationKeys` creates one keyring create-only at a publication's first upload, assigns each object an ordinal in upload order, and records every object name in one update at publish (`storage/src/sealing/keyrings.rs`).
Each assignment carries the end of its keyring lease, and the seal checks it again immediately before each chunk's AEAD, after that chunk's plaintext is read (`unit::SealingKeyring`): a seal whose lease has ended stops, and is retried under a fresh key-home read (`PublicationKeys::renewed`) or refused, so no chunk is encrypted under an expired lease.
A keyring is a GGM cover over `(object, page)` leaves, 16 bits each; a page puncture adds at most 32 nodes (1,312 B), an object puncture at most 16 (656 B) (`keyhome/src/ggm.rs`).
It also records successors, `Successor { patch, page, scope, segment }` (`keyhome/src/keyring.rs`); format `KEYRING_FORMAT = 3`.
Every change is a set addition applied by compare-and-swap to the keyring as freshly read, so a seed a concurrent puncture removed cannot return (`Keyrings::update`).
Page `p` of a unit is leaf `p` of its object, so a page is the unit of encryption; each top-level column of a record-batch page is sealed under the page key's chunk key for that column (M `DeregisteredRootsAreGone`; `keyhome/src/page.rs`).
Pages are sealed with AES-256-GCM under random nonces, or under a per-sealing salted key where frame nonces are a counter (`PageKey::seal_key`).
`UnitKeyrings::lease` keeps a keyring for at most `L_KEY`; a node that writes a puncture drops its own lease at once (`puncture_object`, `erase`).
A keyring is retired once collection has deleted every object it names, and its name is never created again (`UnitKeyrings::retire`, GC `RetireEmptiedKeyring`).

### 1.4 Custody group keys

Custody group keys are the only value-level keys.
A group's key belongs to its origin, the database that created it, and only the origin's revocation tombstones it (M `CustodyKeysInTheKeyHome`).
A failed tombstone write arms a `Revoke` due item due at once (`db/src/multi/reclaim.rs`, `revoke_custody_keys`, `arm_revocation`); the fold already refuses the group's rows, so a reader sees no delay.
A fork child's revocation of an inherited group hides it and rewrites the child's own copies, and leaves the ancestor's key alone.

**Forks share objects and keyrings and never copy keys.**
A change to a keyring reaches every member of the family, idle, parked and unborn ones included, with nothing running (`keyhome/src/lineage.rs`, module doc).

---

## 2. The read law for erasure

`index/src/read.rs` is the one read entry, and applies its filters in this order: floor, definitions, fork and restore caps, lineage erasures, custody-group revocation, missing key.
Filters 4 and 5 are one `LineageErasures`, built once per fold-metadata version, erase set and table catalog.

- **Lineage erasures.** A read masks the erases of its lineage chain: its own erase ledger, every ancestor's, and every lost database's whose declared successor it descends from, entries issued after the fork included (M `EraseCoversTheIssuerAndItsDescendants`; `db/src/domain/erasure.rs` `through_losses`).
  A read skips every non-erase version of an erased iid at or below the erase's `t_e`, unflushed versions included; scans, point reads, ranked search verification and a transaction's read set use the same rule.
- **Own erases** apply at once, through the database's own fold.
- **Ancestor erases** apply within `L_KEY` of the ancestor's writer advancing its masking mark (§3): `MaskingMarks::leased` keeps each ancestor's mark for at most `L_KEY` on the keyring lease clock (`db/src/domain/erase_ledger.rs`).
  A flush cut, a root's publication and a due-item reclaim pass read every ancestor's mark afresh (`AncestorMarks::Fresh`), so no object written carries a version an acknowledged erase hides.
  **Divergence:** IDEAL §6.2 step 1 hides the entities in every descendant "from that moment"; the code hides them in a descendant within `L_KEY`.
- **Custody groups.** A revoked group's rows read as absent, the ancestors' revocation records applied within the same `L_KEY` bound.
- **Missing key.** A page whose key is missing reads as absent only where the read's masks hide every version it may carry (`index/src/read.rs`, `explain_missing_page`); a custody-group cell whose key is missing reads as absent only where its group is revoked (`index/src/fold_meta/missing_key.rs`, `Custody::explain_missing_key`, called from `node/src/serving/custody.rs`).
  Before refusing, the read reads every ancestor's mark once afresh and resolves again (`explain_missing_page_remasked`, `Snapshot::remasked`, `AncestorRemask`).
  Anything still unexplained refuses `rtdb/unit-unreadable`, a Fault (`storage/src/error.rs` maps `KeyPunctured`; M `MissingKeyNeedsAnExplanation`).
- **Restart.** A read that meets an unreadable unit before delivering anything restarts once on the newest root, then returns the error (M `ReadsRestartRatherThanWait`; `node/src/serving/restart.rs`).
  A writer that meets one follows successors, re-reads its ledgers afresh and decides again (`db/src/multi.rs`, the `UNIT_UNREADABLE` arm before `follow_successors`).
- **`rtdb/erasure-pending`.** A read at a cut below an erase whose ledger entry its masks do not yet carry refuses `rtdb/erasure-pending` (Busy, retryable) while a file or the live index may still carry the erased rows (`cell/src/read_capture.rs`, `require_erasures_masked`; change pages through `cell/src/retained_batches.rs`).
  It clears once the entry is written and read, which happens before the erase is acknowledged, never at the rewrite.
  **Divergence:** IDEAL §4 has no pending refusal; the code needs one for the interval between the erase's commit and its ledger entry.
- **Compaction materializes, never enforces.** A job records the newest entry of each ledger of its chain; the writer re-reads the ledgers inside its publish and refuses the output with `rtdb/publish-ledger-overtaken` once any ledger carries a newer entry (`db/src/domain/erase_ledger.rs` `OVERTAKEN`, `db/src/multi/flush.rs`).
  A flush cut replaces every version its chain's ledgers hide by a payload-free erase of the same iid at the same system time (M `EraseCoversTheIssuerAndItsDescendants`).
- **Caches.** The committed-head mirror answers an exact read only if no masking record lies between the head it read and the log's head, `QuorumHead::agrees_through` (`last_masking ≤ committed`, `db/src/multi.rs`), and no chain ledger moved (`node/src/multi_serving.rs`, `mirrored_head`).
  The masking class is erase effects, custody-group revocations and transfers, `Restored` and `Punctured`; floor raises and `EraseRecorded` are not masking (`db/src/db_log.rs`, `masking`).
  A checkpoint carries `last_masking` (`db/src/multi/flush.rs`), and a fork child starts at `min(parent last_masking, cap)` (`logkeeper/src/log.rs`, `fork_child`).

---

## 3. Erase ledgers, revocation records and masking marks

**Erase ledger.** One create-only entry per erase a database admitted, at `data/<domain>/erase-ledger/<issuer>/…`, naming the subjects' keyed iids by table, `t_e` and `erase_by` (`db/src/domain/erase_ledger.rs`, `Entry`, `write`).
Subject pages are written before the entry, so a listed entry is complete; each page carries at most 4,096 subjects (`LEDGER_PAGE_SUBJECTS`).
Entries are units of the issuer's family, sealed under a publication keyring like any other (`KeyFamily::EraseLedger`, `storage/src/sealing/unit_store.rs`).
Nothing copies an entry: descendants read ancestors' entries in place (`LedgerReads::refresh`, `LedgerErasures`).
What one database or job keeps of its chain's ledgers is bounded by `erase_ledger_bytes` (64 MiB default, 64 B per iid, `SUBJECT_BYTES`); past it a refresh refuses `Overloaded{erase}` and keeps what it last read.

**Revocation records.** One create-only record per log position that revoked custody groups, at `data/<domain>/erase-ledger/revoked/<issuer>/<position>`, naming the groups (`write_revocation`, written from `db/src/multi/reclaim.rs` `record_revocations` once the revocation commits).
Descendants read them with the ledgers, made before or after the fork; the writer arms a `Revoke` due item on every descendant so a parked one is woken to rewrite its own copies.

**Masking marks.** `masking-mark/<domain>/<db>` in the directory registers, `MaskingMark { erase, revocation }`, the newest ledger entry and revocation record (`directory/src/registers/masking_mark.rs`).
The writer advances it by conditional put, never backwards (`advance_masking_mark`), after writing the entry or record and before acknowledging the erase or revocation (`db/src/multi/erase_ledger.rs`, `write_owed_ledger_entry`).
A writer opening the database advances it over whatever its ledgers carry (`MaskingMarks::repair`).
A read lists a ledger only where the mark has moved past what it last read, so a steady read costs one mark read per ancestor per `L_KEY` and no listing.

**Who reads them.** Every read and every flush cut of the database and of each descendant (§2); compaction planning and publish; the erase job and its audit (§4).
Caches answer only under the `last_masking` gate of §2.

---

## 4. The erase job

### 4.1 Admission and arming

`erase_rows` (`db/src/multi/adapter_erase.rs`) refuses an undefined table, a table not declared erasable, a family erase from a database that is not its lineage root, and a backlog past `erase_backlog`.
It records the selector's digest under the transaction key create-only, so a different request under the same key is refused, and records what the selector resolved, by keyed iid only.
The erase commits as an ordinary transaction; its deadline is folded: `erase_by` = the head's system time at the erase + `LEGAL_ERASURE_BOUND` (30 days) (`index/src/fold_meta/erasure.rs`, `record_erase`).
Then, before the caller is answered (`db/src/multi.rs`, the erase path; `db/src/multi/reclaim.rs`):

1. `write_owed_ledger_entry` writes the ledger entry, publishes its keyring and advances the masking mark.
2. `refresh_ledgers` makes the entry part of every later read's masks.
3. `finish_pending_erasure` appends `EraseRecorded { at }`, which **arms** the receipt, and arms the database's due items (`arm_obligations`).

Until `EraseRecorded` folds, the receipt carries `Erasure::Pending`; writes and `tx_status` refuse `rtdb/erasure-pending` (`require_armed_erasure`, `tx_status_in`).
Once folded the receipt reads `Erasure::Armed { unreadable_by: erase_by }` (`tx/src/transact/erase_apply.rs`, `arm_erasure`, `settle_erasure`).
A writer that stopped between commit and entry writes the owed entry on its next pass (`ensure_pending_ledger_entry`).
While any erase has an open deadline the database owes an `Erase` obligation due at once, which drives the issuer's Erasure timer (`db/src/multi/obligations.rs`, `cell/src/due.rs`).

### 4.2 Footprint

`Collector::run_erasures(issuer)` (`db/src/domain/erasure.rs`) walks every member of the issuer's lineage tree with a root, each through its newest root, the roots its registry names and the root a fork child born on its parent still reads.
A data file's locator routes each erased iid through the file's page index to the event pages that carry its versions; statistics, write history and other derived objects are reached whole, and so is a table's sketch page (M `EraseCoversTheIssuerAndItsDescendants`; `index` `footprint`, `PageKind`).
A file that carries a search run over other files' rows is reached whole, and its runs are read before it is rewritten (FTS, lines 282–286).
A file the locators reach is left as it is only where the pass read it whole and found no erased version at or below `t_e`.
Coverage is recorded per database and per root, so a root a descendant cuts after a pass is walked by the next pass (`erase_ledger::covered`, `record_covered`).

### 4.3 Successors and puncture

For each reached file the job merges a replacement without the erased versions (`SegmentCompactor`, `successor_job`), clears its derived files, and writes every replacement of one database into one patch object, `data/<domain>/patches/<issuer>/<position>-<id>`, sealed (`PublishedPatch::publish`, `KeyFamily::ErasurePatch`).
A patch is durable and its keyring published before any successor names it; its uploads are tagged pending and collection deletes none until the swap names them (`tags::EraseUploads`; GC lines 221–222).
Then one compare-and-swap per keyring (`UnitKeyrings::erase`) records `successor[0] = (patch, entry, scope = issuer, segment)` on the first page of the file's data object and punctures **whole** every object of the file, taken from the file's own object table, that no root outside the issuer's subtree reaches (`replaced_erasures`, `outside_reach`).
An ended ancestor of the issuer counts as inside the subtree, so its objects only the subtree reads are punctured.
Sketch pages of an erased table that no outside root names are punctured too (`erase_sketch_pages`).
A swap that punctured is recorded beside the ledger, and each writer of the subtree appends a masking `Punctured { issuer, erase }` at its next root (`record_punctured`, `db/src/multi/flush.rs` `log_punctures`).
A reader follows the successor scoped to itself or its nearest ancestor across every page of the data object before opening any (`LineageSuccessors`, at most 64 links); every other database reads the file itself.
**Divergence:** IDEAL §6.2 records a successor per page and punctures the old page's leaf; the code records one successor per file and punctures whole objects (`Puncture::Pages` exists but the job never uses it).
**Divergence:** `Successor.segment` records the issuer's registered writer epoch, not a segment ordinal (`TODO(wp3-keyhome-d23ae830)` in `erase`).

### 4.4 Deadline

Every puncture must land by `erase_by − L_KEY`.
The job does not schedule against it; it judges each landing by the lower bound of a keeper-witnessed bound on now asked after the landing (Logkeeper's `bounded_time`, whose reused interval is widened down for the time since), never by the node's clock (`judge_punctures`).
A pass with no witness records the landing unjudged, counts `rtdb_erasure_puncture_unjudged_total`, and the next pass that gets a witness judges it.
Collection judges a kept file an erase condemned against that erase's `erase_by` the same way (`condemned_until`; GC `DisposalPass`).

### 4.5 Audit and completion

After each pass that reached a database, an audit walks every current root of the issuer's subtree as that database reads it and reads every file of an erased table, trusting no summary and no locator (`EraseAudit`, `audit_erased_content`).
It reads routed data pages, every document of each search run, each original only the subtree reads as stored and page by page, and fails while a sketch page or a punctured original's metadata or derived object still opens.
It also fails while a catalog record carries value-derived bytes outside sealed units: valid-time bounds finer than the 35-day grain, or a search record finer than its root (`value_bearing`, `rtdb_format::catalog_time`).
It reads at most `erase_audit_pages` pages a pass and records each object read clean, so a later pass resumes.
Coverage is recorded only once the audit passes, so an erase is complete only then; a failed audit counts `rtdb_erasure_audit_failed` and fails the pass, an unfinished one fails it as Busy, and the Erasure timer fires again.

### 4.6 Incidents

Each incident is counted, logged once, and fails the pass with `rtdb.multi/erasure-incident`, so the timer logs it and fires again (`ErasureIncident::raise`, `failure`; counters in `maintenance/src/gc.rs`, `erasure_incidents`).

| Variant | Raised when | Counter |
| --- | --- | --- |
| `PunctureLate` | a keeper witness after the landing is past `erase_by − L_KEY` | `rtdb_erasure_puncture_late_total` |
| `ReachedPastDeadline` | a live database still reaches a condemned file past `erase_by` (`db/src/domain/collection.rs`) | `rtdb_erasure_reached_past_deadline_total` |
| `LostPage` | a reached data object has pages punctured with no successor, so it cannot be rewritten; the job refuses rather than puncture rows nobody erased | `rtdb_erasure_lost_page_total` |
| `Unsealed` | the job or audit reaches an object stored unsealed, which no puncture can make unreadable; it refuses loudly rather than skip it | `rtdb_erasure_unsealed_total` |
| `IssuerUnresolved` | a disposed issuer has no root while a fork child or open fork edge still reads its files | `rtdb_erasure_issuer_unresolved_total` |
| `PassContended` | a pass exhausts its rebuilds on `successor-moved` within `DEADLINE_MARGIN` of the `erase_by` of an erase it still owes; it fails with `successor-moved`, not the incident error | `rtdb_erasure_pass_contended_total` |
| `PassFailedNearDeadline` | a pass fails with any other code but `rtdb.multi/erasure-incident` within `DEADLINE_MARGIN` of the `erase_by` of an erase it still owes, `Busy` included; it fails with that error unchanged (`Collector::run_erasures`) | `rtdb_erasure_pass_failed_near_deadline_total` |

A landing no witness judged is counted as `rtdb_erasure_puncture_unjudged_total` without failing the pass.

### 4.7 Predicates, boundary and scope

- **Predicate.** A predicate selector (`rtdb_types::ErasePredicate`, typed ranges over `EntityId::handle_bytes`) resolves in the issuer to every entity its ranges carry in any version at or below the latest cut (`adapter_erase.rs`, module doc); one whose ranges exceed `PREDICATE_READ_BYTES` refuses `Overloaded{UnpublishedBytes}`.
  It is sealed under the erase's own predicate key in the key home before the erase transacts, and the ledger entry names the sealed record and the erase's scope (M `PredicateEraseReachesDescendants`; `db/src/multi/erase_predicate.rs`).
  Each database of the scope resolves the predicate against its own head when its ledger refresh first reads the entry, and its writer records the resolution under `erase-ledger/resolved/<issuer>/<position>/<database>`; the erase job resolves each member it walks from its roots without waking it (`Collector::resolve_predicate_roots`).
  Every read and pass masks the union of the entry and every recorded resolution; the decisions are `db/src/domain/erase_predicate.rs`.
  Once every database of the scope, rooted, rootless or disposed, has a complete resolution recorded, and every rooted one is covered, the job destroys the predicate key (`spend_predicate_key`), so no record keeps the predicate readable.
  A disposal first records the ended database's resolution from its final root, and is refused `DISPOSAL_AWAITS_RESOLUTION` while it cannot, raising `DisposalUnresolved` within `DEADLINE_MARGIN` of the deadline (`Collector::resolve_before_disposal`).
  A read that must resolve a predicate whose key is gone is refused `PREDICATE_SPENT` and counts `rtdb_erasure_predicate_spent_total`.
  A complete resolution reads every root a fork can still be cut from, so once the key is gone the recorded keyed iids stand in for the predicate.
  One that resolves nothing in the issuer transacts `Op::EraseScope` where the issuer has a fork child, whose entry names the table with no pages, and nothing otherwise.
  **Divergence:** IDEAL §6.2 rewrites an object whole only past ~30% dense footprint; the code always replaces reached files whole.
  **Divergence:** IDEAL §6.2 resolves a predicate once at the latest cut; the code resolves it once per database of the scope, since the issuer cannot read a descendant's own rows.
- **Boundary.** An erase covers every version with system time at or below its admission time `t_e`, in the issuer and in every descendant, a descendant's own versions included; a later version is new data (M `EraseCoversTheIssuerAndItsDescendants`).
- **Scope.** The issuer and its descendants, with a declared loss's successor counted as a descendant of the lost database (`family`, `in_subtree`).
  A family erase is an erase by the lineage root (`EraseReach::Family`); only the root, or a lost root's declared successor, may issue one.
- **No pool crossing.** The job runs on the issuer's pool nodes from its Erasure timer and writes only domain objects and keyrings: never a head, a name, a seal or a wake, and no database wakes (`run_erasures` doc; M same invariant).
  A parked descendant is covered from its root alone.

---

## 5. Storage classes

| Copy | Made unreadable by | Code / spec |
| --- | --- | --- |
| Published objects: data, metadata, derived files, catalog pages, sketch pages | puncture in their publication keyring, final within `L_KEY` | `UnitKeyrings::erase`, `puncture_object` |
| Erase ledger entries, revocation records, patches | sealed units; go with the issuer's prefixes and keyrings at disposal | `KeyFamily::{EraseLedger, ErasurePatch}`; M `DeregisteredRootsAreGone` |
| Objects collection deletes | puncture of the deleted object's subtree, then keyring retirement | `collection.rs` `puncture_retired`; GC `RetireEmptiedKeyring` |
| Log records on keepers | `K_S` deleted at the covered drop | §1.1 |
| Node disk cache, zone peers, provider replicas, backups | already ciphertext under keyrings; dead once the leaf or keyring is | M `DomainReadTiers`, `PeerCacheIsAHint` |
| Plaintext cache | an entry never outlives its keyring lease; the puncturing node drops its entries first | `storage/src/sealing/plaintext_cache.rs`; M `PlaintextCacheFollowsKeyLeases` |
| Committed-head mirror | answers only under the `last_masking` gate | `QuorumHead::agrees_through` |
| Key home itself | unversioned, two buckets; no read tier, replica or backup can name it | `keyhome/src/lib.rs` |

**Families that pass through unsealed** (`storage/src/sealing/unit_store.rs`, `KeyFamily::sealed`): `roots/` registry, `db/<db>/roots/` root objects, `lineage/` `unrooted/` `family/` records, `disposed/` tombstones, `collection/` lists and `tags/` upload tags, which carry names, ids and positions only; and `~rtdb-v1/<db>/` wrapped token keys.
A key in no family is refused `rtdb/unsealed-key-family`, read or written, so a new kind of object cannot reach the provider unsealed (`a_key_in_no_family_is_refused_and_never_reaches_the_provider`).
Catalog pages are sealed but never punctured, so they must not carry value-derived bytes; valid-time bounds are coarsened to a 35-day grain and the audit enforces it (FTS line 525, §4.5).
**Divergence:** IDEAL L6 gives every key one home; `~rtdb-v1/<db>/` keeps token keys, wrapped by the generation-keyed `crypt::KeyService`, in the data bucket (`store/src/keys.rs` `DatabaseKeys`, used as `token_key_service` in `db/src/multi.rs`).
**Divergence:** IDEAL §5 calls catalogs value-free; the code admits coarsened value-derived bounds and checks them in the audit.

---

## 6. Laws

Evidence is named by path; "unverified" means no test or proof was found.
Tests in `db/src/multi/tests/erasure.rs` are cited by name alone.

1. **ER-1 Sealing.** Every durable object in a domain is a unit sealed under a publication keyring, or of a family that carries names, ids and positions (or wrapped token keys); a key in no family is refused.
   Evidence: `storage/src/sealing/unit_store.rs` tests `a_key_in_no_family_is_refused_and_never_reaches_the_provider`, `every_key_the_domain_writes_has_a_family`; `e2e/tests/scenarios.rs` `after_search_a_fork_an_erase_and_a_refused_loss_every_object_is_sealed_or_passthrough_and_no_trace_of_the_successor_is_left`.
2. **ER-2 Logical erasure at acknowledgement.** An acknowledged erase hides its entities at every cut of the issuer, its own cut and older ones included, before any rewrite.
   Evidence: `an_acknowledged_erase_hides_its_rows_at_a_cut_older_than_itself`, `a_descendants_unflushed_version_is_hidden_at_once_and_never_reaches_an_object`; `node/src/multi_serving.rs` tests `a_read_before_an_erase_reads_the_row_absent_before_its_rewrite`, `an_exact_read_at_or_after_an_erase_masks_the_row_its_unrewritten_file_still_holds`.
   Abstract model: `verification/rtdb/RTDB/Erase/Meta.lean` `visible_without_erased_prefix`, `meta_noninterference`.
3. **ER-3 Pending refuses, never answers.** Between an erase's commit and its ledger entry, a read below it that could see its rows refuses `rtdb/erasure-pending`, and the receipt stays `Pending` until `EraseRecorded`.
   Evidence: `a_read_before_an_erase_its_masks_do_not_hold_is_refused_while_a_file_holds_the_row` (`node/src/multi_serving.rs`); `an_erase_receipt_its_retry_and_its_status_are_armed_under_the_erases_deadline`, `a_follower_folds_an_erase_receipt_armed_as_its_writer_does`.
4. **ER-4 Descendants within `L_KEY`.** A descendant masks an ancestor's new erase or revocation within `L_KEY` of the ancestor's mark advancing; marks only move forward.
   Evidence: `a_descendant_reads_an_ancestors_new_erase_within_l_key_and_reads_its_mark_once_per_l_key`, `a_writer_stopped_between_an_erase_entry_and_its_masking_mark_leaves_its_successor_a_mark_covering_the_entry`; `directory/src/registers/masking_mark.rs` `a_masking_mark_only_moves_forward`.
5. **ER-5 Missing key needs an explanation.** A missing key reads as absent only where an erase or revocation in the read's masks explains it, after one fresh re-read of ancestors' marks; otherwise `rtdb/unit-unreadable`.
   Evidence: `index/src/fold_meta/missing_key.rs` tests; `node/src/serving/restart.rs` `a_read_that_finds_a_unit_punctured_under_its_root_answers_from_the_newest`, `a_unit_still_unreadable_on_the_newest_root_is_returned_after_one_restart`. The page-level `explain_missing_page_remasked` path: unverified by a named test.
6. **ER-6 Puncture only within scope.** An object is punctured only where no root outside the issuer's subtree reaches it; every other database keeps reading it.
   Evidence: `only_the_issuers_scope_follows_the_successor`, `an_erase_punctures_what_an_ended_ancestor_holds_that_only_its_subtree_reads`, `an_erase_by_the_parent_of_a_capped_fork_keeps_the_parents_version_above_the_cap`, `an_erase_punctures_a_file_only_an_unborn_forks_edge_still_pins`.
7. **ER-7 No successor without its patch, no puncture without its successor.** A patch is durable and published before a successor names it; successor and puncture land in one keyring swap; a retry writes nothing new.
   Evidence: `a_pass_that_crashes_after_publishing_its_patch_and_before_its_swap_leaves_every_page_open_and_a_rerun_completes`, `a_pass_that_crashes_after_its_swap_leaves_no_page_without_its_successor_and_a_rerun_completes`, `collection_keeps_an_erase_upload_until_its_pass_names_it_whatever_the_writer_epoch`; `storage/src/sealing/keyrings.rs` `an_erase_records_its_successor_and_puncture_in_one_update_that_a_retry_repeats_harmlessly`.
8. **ER-8 Every copy dies with its leaf.** A copy of a punctured object, a backup or replica included, no longer opens on any node once its keyring lease ends.
   Evidence: `a_copy_of_an_object_whose_leaf_is_punctured_does_not_open`; `storage/src/sealing/keyrings.rs` `a_keyring_is_read_again_once_its_lease_ends`; `storage/src/sealing/unit_store.rs` `a_punctured_objects_units_refuse_as_erased_once_the_keyring_lease_ends`; `e2e` `an_erased_entity_reads_absent_at_every_cut_in_the_issuer_and_a_fork_child_and_its_key_bytes_are_gone` (step 4).
   Abstract model: `verification/rtdb/RTDB/Erase/Physical.lean` `erasure_complete_unrecoverable`.
9. **ER-9 Log copies die with `K_S`.** A segment is dropped only under a checkpoint covering it; `K_S` is deleted before keeper bytes; a dropped segment's records refuse `Punctured`.
   Evidence: `e2e` `an_idle_awake_databases_roll_drops_the_old_segment_and_its_log_copy`, `a_dropped_segments_key_leaves_its_keeper_bytes_unreadable`, `a_parks_drop_verifies_its_checkpoint_against_the_stored_root_and_erases_the_segment_key`.
   Abstract model: `Physical.lean` `leaf_digest_of_ciphertext` (a log leaf digests ciphertext, so dropping the key changes no chain).
10. **ER-10 Completion needs the audit.** An erase is complete only once an audit that trusts no summary or locator reads no erased version in any reachable page of the subtree.
    Evidence: `the_audit_finds_what_an_erase_left_reachable_before_its_job_and_nothing_after`, `an_erase_whose_audit_finds_a_leftover_readable_page_does_not_complete`, `the_audit_reads_an_erased_version_in_a_file_whose_summary_says_it_holds_none`, `the_audit_fails_while_an_object_of_an_original_whose_data_was_punctured_still_opens`.
11. **ER-11 Deadline by witness, incidents by name.** A landing is late only by a keeper witness; late punctures, unsealed objects, lost pages, unresolved issuers and condemned files reached past `erase_by` each raise their incident and fail the pass.
    Evidence: `a_puncture_is_late_by_keeper_witnessed_time_and_never_by_the_nodes_clock`, `punctures_no_witness_could_judge_are_judged_late_by_the_next_pass_that_gets_one`, `a_late_puncture_is_raised_as_an_incident_and_counted`, `an_erase_reaching_an_object_stored_unsealed_refuses_and_raises_an_incident_rather_than_skip_it`, `the_audit_catches_a_leftover_page_that_still_opens_beside_punctured_ones_and_the_job_raises_the_lost_pages`, `an_erase_of_a_disposed_issuer_with_no_root_left_that_a_fork_child_still_reads_is_refused_as_an_incident`, `a_disposed_issuers_condemned_file_a_live_child_reaches_is_due_by_erase_by_and_raised_past_it`.
    That punctures actually land by `erase_by − L_KEY` under load: unverified.
12. **ER-12 Scope and boundary.** An erase reaches every version at or below `t_e` in the issuer and its descendants, parked ones without waking them, and nothing else.
    Evidence: `an_erase_reaches_the_issuer_and_a_fork_childs_inherited_and_own_versions_but_not_a_later_one`, `a_parked_descendant_is_covered_without_being_woken`, `an_erase_pass_reads_only_its_issuers_lineage_tree`, `a_lost_databases_successor_and_the_forks_taken_before_the_loss_are_covered`.
13. **ER-13 Compaction never resurrects.** A job planned before a newer ledger entry is refused at publish and planned again.
    Evidence: `a_descendant_compaction_planned_before_a_ledger_entry_is_refused_and_planned_again`, `the_writer_refuses_at_publish_a_job_an_ancestor_erase_overtook_after_it_came_back`.
14. **ER-14 Caches answer only below the last masking record.**
    Evidence: `db/src/multi/tests.rs` `a_committed_head_agrees_with_the_log_until_a_masking_record_passes_it`; `db/src/db_log.rs` `a_settle_masks_iff_the_effects_it_settles_erase`.
    The plaintext cache's lease bound: `storage/src/sealing/unit_store.rs` `a_punctured_objects_cached_plaintext_refuses_as_erased_once_the_lease_ends`, `a_buffer_pool_over_sealed_units_serves_nothing_of_a_punctured_object_past_the_lease`.
15. **ER-15 Revocation.** A revoked group's rows are absent at once in the database and its descendants; the origin's key is tombstoned, retried through a due item; a child's revocation of an inherited group leaves the ancestor's key.
    Evidence: `db/src/multi/tests.rs` `a_revoked_custody_groups_key_is_gone_once_the_revocation_commits_and_a_reclaim_pass_finds_nothing_left`, `a_failed_custody_key_destroy_arms_a_revoke_due_item_now`, `a_childs_revocation_of_an_inherited_group_drops_its_own_copies_and_leaves_the_parents_key`, `a_parents_revocation_after_the_fork_hides_the_childs_unplaced_rows_and_the_childs_rewrite_drops_them`.
16. **ER-16 A deleted lineage key never returns.**
    Evidence: `keyhome/src/lineage.rs` (the `destroyed` marker); `verification/rtdb/RTDB/Erase/Keys.lean` `key_never_recreated`, `destroyed_mirrors_reject_delayed_creation`.
17. **ER-17 Predicate resolution.** A typed predicate masks exactly the matching versions through its admission time in the issuer and descendants.
    Membership comes from a union of the issuer's IIDs and recorded or local resolutions, independently of resolution order.
    A root resolution is complete at a cut at or after the admission time, and a writer resolution is complete at the writer's head.
    An empty issuer selection still records a scope-only entry when the issuer has a fork child.
    Proof and correspondence are in `RTDB.Erase.Predicate` and `verification/rtdb/shells/predicate-erasure.json`.
18. **ER-18 Predicate key spend and disposal.** The key is spent only after every scoped database has a complete recorded resolution and the job has covered every scoped database with a root.
    A forkable root's matching versions are covered by that resolution or inherited from one that covers them.
    Disposal records resolution before the first tombstone, and a deferred resolution at the keeper interval’s upper-bound margin or without a bound raises an incident.
    A read that still needs a spent predicate faults and reports the incident.
19. **ER-19 Recorded in-flight limit.** Work missing an erase is served through the inclusive aggregate deadline, judged by the lower bound of a fresh keeper witness.
    The aggregate takes the earliest own-fold deadline and the recorded deadlines in each missed IID's interval from its held mask, exclusive, to its retained mask, inclusive.
    A recorded deadline in that interval may cause an earlier rebase even if it belongs to a different IID.
    A closed own erase uses the earliest timestamp sentinel, and a missing witness while an erase is missed refuses delivery.
    Proof and correspondence are in `RTDB.Erase.Inflight` and `verification/rtdb/shells/predicate-erasure.json`.
20. **ER-20 Bound and receipt stability.** A configured in-flight limit lies between one minute and one day inclusive, and its sum with the rewrite bound fits the legal erasure bound.
    An erase's receipt and delivery gate use the same recorded duration even after a cell configuration change.

**State of the proof assets.**
No active Verus area or TLA model checks the keyring path above.
`verification/verus/erase_kernel` (inventory: active) proves `reclaim/src/erase.rs` (the retired arm/withhold/rotation model) and Store-adapter close admission (`index/src/store/*`, `tx/src/transact/address_close/*`, `node/src/serving/custody_release/*`), none of which `db/src/domain/erasure.rs` calls.
`verification/verus/reclaim_kernel` `footprint_grant` concerns the transaction resolver's write footprints, not erasure footprints.
`verification/tla/RTDBErase.tla` and its configs (inventory: keep, active) model arming, rotation and clipping, the retired design.
The `RTDB.Erase` Lean modules (`verification/rtdb/RTDB/Erase/*.lean`) have no inventory rows; `Live`, `Receipts`, `Timed`, `Views` and `Forks` model the retired design, and only the theorems cited above are design-neutral.

---

## 7. Residue of the previous design still in code

These are not on the erase path of §4, but contradict IDEAL §6 and M `CustodyKeysInTheKeyHome` ("There are no key generations").

- `crypt` still implements a generation-keyed `KeyService` with `DestructionGrant`s (`crypt/src/service.rs`, `crypt/src/key_table.rs`), used for token keys (`store/src/keys.rs`), Kafka sealed frames (`kafka/src/sealed.rs`) and replication.
- `reclaim/src/erase.rs` and `storage/src/reclaim/erase.rs` keep `arm`, `should_withhold`, `pull_inherited`, rotation and disposal plans.
- `replication/src/serving.rs` `require_armed_erase_receipt` still refuses `rtdb/erasure-pending` while "waiting for durable key retirement".
- `rtdb/erased-under-view` survives as `storage::Error::ErasedUnderView` and `crypt::erased_under_view`, which the custody-group open path maps a revoked key to.
- `index/src/fold_meta/erasure.rs` documents `EraseBy::Passed` as "its generation is due for destruction".
- IDEAL §6.2 itself still says a descendant's unflushed versions "die with the daily epoch key"; under §0.1 they die with `K_S`.

---

## 8. Retired from the previous version

- Key generations per database, rotation of tainted units onto a fresh generation, and re-wrapping untainted data keys.
- The six-method key-service port as the erasure boundary.
- `δ_x` armed into the reclamation ledger, the timeliness re-arm, and every clocked deadline law.
- The clip at the rotation cut and re-targeting of fork roots.
- `withheld` and `rtdb/erased-under-view` as the post-deadline refusal of old views.
- Push and pull of inherited erasures into a child's own history; descendants now read ancestors' ledgers in place.
- Disposal plan receipts and erasure receipts as `Op.Receipt` in `H`; the receipt is now `Erasure::Armed { unreadable_by }`.
- The export checkpoint and independent exports as part of the erasure inventory.
- `hosted_replay_custody` (Verus area, retired in the inventory).
- Acceptance of unsealed files in default mode; an unsealed object now raises `ErasureIncident::Unsealed`.
- S3 Object Lock placed by the engine, and provider version ordering, as erasure evidence.
- Separate permit and erasure leases; `L_KEY` is the only erasure timing bound.
- Epoch keys, daily key lists and the keeper at-rest layer (IDEAL §0.1).
