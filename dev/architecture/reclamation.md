# Reclamation subsystem

Erasure reports deadline and custody incidents through the generic `IncidentSink`.
The storage domain requires that sink at construction.
The host registers the stable incident metric names and anomaly codes before opening the domain.

Spec: [reclamation.allium](../../spec/reclamation.allium) · Lean namespace: `RTDB.Reclamation` · Crates: `rtdb-reclaim`, `rtdb-erasure`.

## Scope and invariants

`rtdb-reclaim` is a pure decision kernel computing reachability, orphan/retired-artefact collection verdicts, two-phase disposed fork-leaf birth release (`BirthReleaseCheck`), and disposal verdicts (only its `Gone` verdict authorizes key-series destruction); `rtdb-erasure` executes physical erasure, page patching, collection, and generation-series destruction through `KeyRetirement<CondemnedSeries>`.
Custody groups and per-group keys are application concerns outside RTDB (cross-pass X13).

A raised history floor moves the annex's restorable floor, the catalog's read floor and the next root's reader lease and writer history floors together.
Compaction prunes the complete catalogs and covered log segments drop.
Once a pruned root is the checked recovery basis and the floor's original seal is archived, collection can release the prior recovery and restore bases.
The floor anchor opens a catalog at or below the logical floor, using the catalog's published version frontier.
Seal archive collection retires packs strictly below the floor's physical boundary carried by its head annex.
The history receipt joins a settled physical log prefix with the floor's version and any separately certified owner versions.
Registered roots, claims, open fork edges and birth references continue to protect their roots.
Disposal checks a reference's captured reader roots against bounded batches of the owner's governed objects, including its final retirement.
The tagged retirement follows a complete disjoint walk and a fresh check of the reader roots.
Collection checks the observed head against its log and takes the target database from that same log.
A collection due that finds outstanding retirement records stays armed for another pass without waking a parked database.
An explicit raise keeps its collection due through a park and through suspension.
When the due still owes a pruning publication or a covered log drop, it takes an erasure-purpose writer hold and dispatches the complete-table rewrites.
The timer returns an idle writer it woke to its parked state and continues waiting for storage and lease settlement.
The collection catalog records each attempted log drop by database, segment identity and fenced extent.
Pending survives restart as exact retry bookkeeping, and settlement includes a witnessed deadline for segment key leases.
Logkeeper accepts only `K_S` envelope v3, which authenticates the wrapping pool together with the database, segment and expected head version.
Listing keys is database-wide within the storage domain, and reading a listed key requires its recorded pool's KEK.
Coverage follows a recorded move to a checkpoint of the same database and domain, and an unreadable successor prevents collection.
Orphan collection retains the parked predecessor's key, and a Hot split retains the parent while any successor still needs it.
Logkeeper's drop call admits the fenced segment under verified coverage and sends its live key deletion.
A covered retry verifies coverage and reopens the exact segment before asking Logkeeper to drop it again.
Without that coverage or after a definite refusal, RTDB can only reconcile an existing key tombstone.
The host reads the exact `db/<db>/seg/<segment>` object from its domain key home and follows an observed tombstone with `Change::Keep`.
The locator is stable across a pool move and independent of the wrapping key's availability.
Both regions must acknowledge the key tombstone before the pass retires recovery slots or records settlement.
Keeper byte removal is best effort.
When the drop's second admission refuses the sole new sender as still needed, RTDB retains the fenced extent as withdrawn.
A sender register orders that withdrawal against competing retries, which must register before sending and leave the extent pending after a refusal.
A fresh admission can reopen a withdrawn extent as pending.
The checked dropped ending can initiate a terminal delete only for an exact local extent opened by its predecessor walk.
Only settled segment identities enter the writer's forget callback.
Collection advances through contiguous settled segment extents and stops at the first gap, pending or withdrawn extent, or outstanding lease.
An overlapping settled extent cannot establish collection of a withdrawn extent's copy.
An admitted genesis identifies the first local log position even when a fork's parent publication and the child's birth cut differ.
The bound also requires complete-table pruning, retired-object settlement and evidence from every required shard storage incarnation.
At N > 1 home supplies that evidence from the shards' own Logkeeper databases (SHARD-v2 R1, A21).
Each placed shard reports the position on home's line below which it has collected, at its placement epoch.
A shard's own database certifies its collected position on its head, and the shard's newest root maps that position onto home's line: the root's frontier once the log is collected past the root's checkpoint, else the version of the `Stream` that named the database, else the first uncollected frame of an unrooted log.
A failover or re-seating takes the same database over, so one head covers every writer seat.
A merge retires the database in the placement map, and the shard reports only once every retired database is erased.
A shard that shows nothing, or cannot be read, is left out, and the receipt stays pending.
A shard whose stream lives in home's own log has no storage of its own and covers the whole raise.
A database of one shard passes no evidence.
A clean pass records a candidate on the head and a later pass certifies it after its witnessed lease deadline.
A loss release records final retirement before collection can proceed.
The first release requires the named successor's own registered root or a checked drop of that successor.
A loss whose roots, retirement and lineage have been collected cannot start release again.

## Exact census and first moments

Each database keeps a versioned `CensusRegister` of at most 64 groups and `BoundedAdd` counters plus an exact ungrouped remainder; writer quarantine is the sole unknown census state.
A group is a table and a place selector (`rtdb_value::place::Selector`): explicit places, or a place family matching place bytes up to the zero separator.
A row counts in the group of its table whose selector admits the place its storage key names; groups of one table are disjoint, and there are no raw key-prefix groups.
The register digest binds the canonical typed form under the domain `rtdb/census-register/v2`.
For every exact census quantity `S`, RTDB maintains its first moment `M = sum(delta_S * commit_ts) mod 2^128` using keeper-witnessed `commit_ts` (never bitemporal system time), continuous across erase, restore, mask, park, move, and suspend, with `as_of` fencing later commits.
Under SHARD-v1, each shard tracks its owned places, splits keep historical moments on the giver while starting the receiver at zero, and merges sum both quantities and moments modulo `2^128`.

## Wrapping generation floors

An owner's fold keeps a durable admission floor per wrapping protection (Bijection R80).
Each update joins by the maximum for that protection, including an exhausted floor after the last representable generation.
A checkpoint records every non-initial floor, and a fork inherits the floor at its birth root even if it reads an older cut of that root.
Restoring rows to an earlier cut and compacting their history preserve this register.
The shared typed judge uses the ordered owner's floor and raises of the selected arm for every unit of a new wrapped put or add.
`RaiseGenerationFloor` orders an inclusive minimum under unrestricted database authority.
A selected raise appends even without row effects and when the requested minimum is already satisfied.
The applied receipt names its ordered cut, for which a hosted submit can request exact frame evidence.
A reissue with a fresh retry key gets its own applied cut, while a retry under the original key returns the original receipt.
An exact generation purge orders the successor of that generation in the same decision, even if it finds no matching row.
The committed family erase ledger names the largest purged generation by protection digest.
An existing descendant or loss successor uses that ledger at its ordered predecessor, so it cannot admit a lower generation merely because its own root predates the purge.
The transaction's floor metadata is staged with its other effects and a global floor change gates shard grants.
A legal-hold put or capture keeps its original image.
Its hold unit and exact generation attachments select the applicable purges, and its image generations do not enter new-wrapping admission.

## Purge exactness across regions

Physical erasure is exact only across every region: the erase job settles every keyring it punctures through the key home (`Keyrings::settle`), which answers only once the recovery region's copy holds the serving region's revision, and records the set it confirmed; the erase status stays pending until it has (spec/erasure.allium, `PunctureReachesEveryRegion`).
The hosted EraseStatus adapter reads the erase ledger at the decoded batch position under the admitted writer scope and carries the original identifier into the purge receipt.
The hosted erase pass reads the issuer's live masking mark before selecting ledger entries.
The pass processes the committed prefix and keeps its due while any listed preparation still awaits publication.
Home's R56 publication book takes the installed scoped grants and the committed masking mark at recovery.
It accepts an outcome from the coordinator's installed end or a durable participant report.
The commit must match the scope home installed, including its plan and inherited origin.
Each committed grant waits for exact version and kept-total evidence from every participant, including empty reports.
Every R28 confirmation names the reporting participant's database at the granted cut.
Home seals those confirmations with the entry for the receipt, so the scoped erase owes no follow-up carry confirmations.
Home assembles that evidence at the granted time and includes every shard database at that cut in the entry.
It writes the entry, arms its purge and publishes the entry's keys before raising the mark.
An uncertain grant or an incomplete commit stops the mark, so a later successful transaction's acknowledgement waits even if its own evidence is ready.
A definite refusal or void passes without an entry.
The shared frozen flush image turns each closed-unit match in its live rows into a tombstone and removes that version's signed entries before publishing the segment.
During one erase attempt, retained roots that read the same physical segment with the same overlay share its exact data-page lookup.
Inherited roots share each rewritten page leaf, and each metadata view receives the evidence its own sections and derived objects require.
A section retraction can name an erased version held in an earlier segment, so the data filter never stands in for signed section inspection.
If a shard named by the erase leaves placement, the purge needs both coverage of its adopted objects and its final log disposal receipt.
The erase pass settles over the family's complete owner inventory (`ShardPlacement::owner_databases`), joined from the newest durable root of the issuer and of every member: each retired owner database not yet collected needs its final log disposal receipt too (SHARD-v2 R53), with no member woken and no resolution record read.
Before its first rewrite each pass records its family window in its rewrite claim: the member and owner databases whose live files may hold one of the erase's units (Bloom filter, then exact unit set), those it found clear, and those with no live root, whose settled disposal it records once judged past its key leases.
The hosted purge receipt (`rtdb_erasure::receipt::settle`, read by the database adapter) settles from those durable records alone: every holding or clear database named by a completed claim attributed to the erase, at its position or at a later one whose erase closes every unit it closes, or disposed; every retired one disposed; and every punctured keyring of those positions shredded in both regions. One rewrite discharges several erases and counts once in each receipt.
The signed `PurgeReceipt.durable_settlement` binds the issuer's erase position for each settled database and the evidence that discharged it.
A rewrite or clear claim is positioned in the issuer's log, while disposal and audited coverage positions are in the member's log.
The receipt also binds the issuer positions whose punctured keyrings settled in both regions.
An attributed staging claim with no discharge makes hosted EraseStatus refuse `erase_staging_held`, so the caller retries status for the same erase.
The physical-removal throttle refuses new writes as `erasure_behind`, so the caller can back off before retrying.
Their ErrorKinds are `ERROR_KIND_BUSY_ERASE_STAGING_HELD` and `ERROR_KIND_BUSY_ERASURE_BEHIND`, with pgwire SQLSTATEs `55000` and `53000` respectively.
A claim also names the databases whose staging still holds one of the erase's units (a staged part carrying one, or a protected payload no staging root of its key group holds whose `collection/staged-payload/…` key custody is not yet retired in both regions); it discharges none of them, and the pass fails retryably until a later pass finds them discarded and retired.
When a rewrite claim finds no matching content and no lost pages, the pass records zero work under the claim.
The pass publishes the counts for a landed swap before auditing or checking recovery-region settlement.
Coverage and regional settlement still require their own evidence.
The erase pass records the retired log's terminal position once keeper time establishes that the receipt's key lease deadline has elapsed.
No member is woken and no member resolves an erase for the receipt: the family wake due and the peer `ResolveFamily` request are deleted (SHARD-v2 R53).
A member resolves locally only when it writes or flushes (ordered apply at N = 1, a scoped derived erase once switched).
The erasure register records the receiving log version that reflects each advancing ancestor ledger prefix.
An erase outside the shared fork prefix uses that first reflection for local ordering.
An exact fork inherits the reflections at or below its selected version, and a raised version floor keeps the last reflection below it as the baseline.
The `resolve_family` due kind and the `ResolveFamily` due purpose stay reserved names: an item or report recorded before the cutover still decodes, and is dropped.
Generation-series destruction treats a generation destroyed only in the serving region as still to destroy, and collection treats a keyring retired only in the serving region as destroying until it settles retired.
Collection also settles the puncture revision for a keyring still protecting other objects, including a retry after the primary puncture landed and the recovery follow failed.
For an expired archive or another orphan without a retirement record, this settlement precedes deletion of the object and release of its claim.
The stored header gives a restarted pass the same seal to settle.
An absent keyring satisfies only an unsealed upload claim.
The regional layout itself is the storage record's ([storage.md](storage.md), "Recovery region").

## Whole-log disposal

The final retirement and the disposal tombstone record the checked terminal position before collection.
Once no retained object or lineage reference needs the database, the terminal segment and its discoverable fenced predecessors enter the durable segment retirement catalog.
A complete tile starts at an admitted local genesis, reaches the exact terminal position, and carries the maximum regional settlement lease deadline.
Only settled extents can form the tile.
A checked empty terminal head or unborn fence supplies the empty case.
A declared loss can release its objects without certifying an unrecorded volatile log tail.
The collector persists the prepared receipt before removing the tombstone so a crash after removal can resume publication.
It creates the permanent disposal receipt only after the tombstone, root objects, root register and final retirement are gone.
Both disposal progress and retired shard storage require this receipt and a keeper witness past its lease deadline.

A typed erase with a source-place hold derives each held copy's placement from the erased version in the selected history, including when reapplying an erase to a restored cut.
An embedded erase with a hold seeks the selected units across the retained cuts of its fork family while it owns the family erase lock.
The issuer writes one copy per source version into `sys.held` in the same decision that closes the units for the family.
Each retained cut contributes the visibility rule of its source table.
Native puts can carry up to 64 generation attachments alongside up to 64 ordinary units.
Each wrapping protection contributes at most one exact generation.
The attachment encodes a fixed tag, the caller's 32-byte protection identity and one big-endian generation.
A reseal replaces the whole row with the current wrapping generations.
Closing a generation through family erasure selects every version wrapped under that exact generation, even when other protections also wrap it.
Fork and restore preserve the original bytes and the inherited closure.
The erase writes each selected source version's canonical image to sys.held before masking the source, and commits both in the same decision.
A held copy stores its hold unit and the source version's exact generations that the decision leaves open.
The canonical image retains every original unit.
The judge, unit index, read masks and physical purge select held copies by their stored attachments.
The ordered judge validates those attachments on every put, including puts emitted by adds in either a mutation or a condition.
Erasing the hold unit removes all its copies, and closing an attached generation removes any existing copy that still carries it.
Flush and compaction publish hold and generation filter evidence.
Older evidence keeps a held file eligible for purge.
R53 patches the actual matching versions in each retained file view, including views inherited across fork and restore.
A clear claim checks those same retained roots for negative unit evidence.
A completed audit records a digest of the committed mask.
The hosted receipt authenticates that digest together with member discharges, audited surfaces and recovery key posture.
Coverage from an earlier selector cannot certify a mask until a new audit passes.

The family purge retires held answer dependency records for the issuer, its members and their owner databases before it records settlement.
The purge retires recognized answers issued under the obsolete held-image attachment premise.
Recognized evidence that fails decoding or violates its declared current premise aborts the purge before settlement.

## Ordered reachability proof preparation

The PC-D15 scenario of `FamilyHead.tla` uses the K11 witness journal for verified catalog preparation, atomic root publication, and authorization.
An exact reach addition invalidates an older negative proof even if the added reference has since been released.
The model separates Logkeeper's checked floor from the family grant, and resolves a delayed effect against the condemned incarnation after a fresh allocation.
Production adoption of these transitions waits for the E4 cutover and the joint recovery and producer contracts.
