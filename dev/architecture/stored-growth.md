# What a cell stores, and what ends it

This page has one row for each kind of thing that RTDB stores: objects, collection records, control registers and rows of the recovery witness.
A new kind enters its row here in the commit that declares it.
`dev/lint-stored-growth.py` compares the first column with the declarations in the code in both directions, and the second column with what the declaration allows.
The check reads no deletion path, so the other columns rest on reading.

The question behind each row is this: a database runs for years at one or two commits per second, nobody erases, restores or drops it, and its history floor never moves. What grows?

- `deleted`: something deletes it, and the last column says on what beat.
- `overwritten`: a fixed number of rows is written again and again.
- `stays`: nothing deletes it.
- `unused`: the family is declared, and no code writes it.

"At disposal" means that the row lives as long as its database.

## What grows without bound

| What | Per what | Why it stays | Size |
| --- | --- | --- | --- |
| Admissions, `collection/object-admission` | Each stored name that was ever retired or closed | It refuses a late write under a name whose object is gone | About 40 bytes and one name. A pass lists the names of a directory, so its requests grow by one per thousand names. |
| Recovery history, one chunk per 16 log records, with its manifest | Commits | It is the history itself, and goes only below the history floor | The size of the log |
| Tombstones of punctured keys, in the key service | Each publication and each log segment | A key that is gone must stay gone in both regions | One small row each |
| Releases, `collection/keeper-release`, for staging that was given up | Each abandoned or discarded publication | It goes below the history floor and after the receipt retention, but no earlier than thirty seconds after the closing, whichever is later | One small row each |
| Member records, `register/member` | Each node process that crashed | A clean stop withdraws the row, and a crash leaves it. The census of members reads every row. | One row each |
| Progress of an erase, `KeyFamily::EraseProgress`, and the records of a restore, `KeyFamily::AdapterEvidence` | Each erase and each restore | They end only with the database | A few small objects each |
| Recovery images, with `witness/barrier`, `witness/manifest`, `witness/tenure`, `witness/parked` and `witness/part` | Each recovery pass, and each awake database in it | Nothing deletes an image, and the recovery bucket denies deletion | A full copy of each awake database in each pass |

One bound has to be decided: recovery images need a retention and a right to delete, before the recovery of a region is offered to users. [The choice](second-region-outage-proposal.md#what-the-images-cost) is the owner's.
The other rows are small. They are listed so that nobody takes them for bounded.

## Stored objects

| Name | State | What | Written per | Ended by, and on what beat |
| --- | --- | --- | --- | --- |
| `KeyFamily::Object` | deleted | Data files, runs, packs and images | Publication | Collection, once no root, claim or fork names the file, with each publication and each collection due |
| `KeyFamily::CatalogPage` | deleted | Pages of the catalog | Publication | `sweep_retired_catalog_pages`, once the keyring is retired in both regions |
| `KeyFamily::RootOfPositions` | deleted | Published roots by log position | Publication | `retire_root_objects`, by the ranking of roots, the register and the claims |
| `KeyFamily::EraseLedger` | deleted | Entries and pages of an erase, and an empty marker once it is settled | Erase | `retire_erases`, once the receipt is settled and the windows elapsed. The marker goes at disposal. |
| `KeyFamily::EraseProgress` | deleted | Progress facts of an erase | Step of an erase | At disposal only. The retirement of an erase removes its ledger entry and pages, and leaves these. |
| `KeyFamily::ErasurePatch` | deleted | Files that an erase puts in place of others | Rewritten file of an erase | Claimed before the upload and collected as an ended upload, or at disposal |
| `KeyFamily::AdapterEvidence` | deleted | Seals of adapter receipts and of restores | Restore, with its opening, and 256 records of the log for each pack | The archive drops a pack below its own bound. The records of a restore stay until disposal. |
| `KeyFamily::WrappedTokenKey` | deleted | Wrapped token keys of a database | Token key generation | At disposal |
| `KeyFamily::HeldAnswer` | deleted | Recorded answers | Different recorded read at a cut | `collect_retired`, a day after the commit that replaced their cut or below the history floor, an erase of what they name, or disposal. The answers of the newest cut stay until a commit replaces it. |
| `KeyFamily::ManifestOfIds` | deleted | Birth records, fork edges and receipts of the lineage | Birth, fork, loss | The steps that end a database remove edges and birth records. The receipts among them stay. |
| `KeyFamily::CollectionOfNames` | deleted | The collection records below | See below | See below |

## Collection records

| Name | State | What | Written per | Ended by, and on what beat |
| --- | --- | --- | --- | --- |
| `collection/roots` | deleted | The root register | One per database, written at each publication | At disposal |
| `collection/retired` | deleted | What a root no longer names | Publication that retires something | Its collection, once every file is gone |
| `collection/final-retirement` | deleted | What the ended database no longer names | One per disposal | At disposal |
| `collection/claims` | deleted | Protection of an upload | Upload | Publication, or `collect_orphans` after an abandoned one |
| `collection/segment-drops` | deleted | Journal of dropped segments | Dropped log segment | The journal's own reconciliation, at the latest at disposal |
| `collection/log-keys-retired` | deleted | Proof that no key of an ended log is left | One per ended log | At disposal |
| `collection/key-sweep` | deleted | Place of the sweep over segment keys | One per database | At disposal |
| `collection/segment-drop-cursor` | deleted | Place of the pass over the segment journal | One per database | At disposal |
| `collection/keeper-release` | deleted | Index of outstanding keeper work | Dropped segment, and publication given up | `settle_keeper_release` for a segment. Staging that was given up waits for the history floor, see above. |
| `collection/keeper-journal` | deleted | Genesis stores and their settlement | One per registered segment, including settled segments | Disposal or ended-node cleanup after sealing the log. A bounded pass removes late writes. |
| `collection/keeper-work` | deleted | Pool directory for keeper retries | One name per pending segment | Settlement removes it before the database index. A bounded scan in any pool removes late names after payment or sealing. |
| `collection/keeper-registration` | stays | Whether the keeper journal accepts duties | One per log | Closure survives journal cleanup and refuses delayed registrations. |
| `collection/staged-payload` | deleted | Key custody of a staged page | Staged page | `retire_staged_payload`, at the start of a writer and around each publication |
| `collection/segment-demand` | deleted | Hint that segment work is owed | One per database | `segment_collection_due`, once no segment is pending |
| `collection/tombstone` | deleted | Mark of a disposal under way | One per disposal | `forget_tombstones`, once the disposal is ready |
| `collection/retired-key-leases` | overwritten | Lease deadlines of punctured keys, merged | One per database | Stays after the disposal, sealed |
| `collection/held-answer-floor` | overwritten | Floor of the recorded answers | One per database | Stays, or the fence would start at generation zero |
| `collection/claims-closed` | stays | Mark after which no writer of the database stores anything | One per disposed database | Never |
| `collection/erases-closed` | stays | Mark after which nothing is stored for an erase of the database | One per disposed database | Never |
| `lineage/<ended>/unconfirmed-holds` | stays | Retention holds that an ended database left in the slot of its family, and whether the retention authority decided. No sweep removes it, before the decision or after | One per ended database, at most 32 MiB (`rtdb/unconfirmed-holds-full` past that), one entry per hold | Never |
| `collection/lost-cut` | stays | What a declared loss lost: its end, and the ids of at most 4,096 pins | One per lost database | Never |
| `collection/disposal-ready` | overwritten | Proof that a disposal was prepared | One per disposed database | Never |
| `collection/disposal-settled` | stays | Receipt of a disposal | One per disposed database | Never |
| `collection/object-admission` | stays | Admission of a stored name | Stored name | Never |

## Control registers

| Name | State | What | Written per | Ended by, and on what beat |
| --- | --- | --- | --- | --- |
| `register/route` | deleted | Placement of a database | One per database | At disposal |
| `register/route-name` | overwritten | Binding of a name | One per name | A disposal releases the name, and the row stays |
| `register/route-journal` | deleted | Changes of routes | Create, move, end | Trimmed to the newest 2^20 changes of a pool |
| `register/route-journal-bounds` | overwritten | Tip and floor of the journal | One per pool | Never |
| `register/route-pool-closure` | stays | End of a pool | One per closed pool | Never |
| `register/route-pool-drain` | stays | Start of a pool's end | One per drained pool | Never |
| `register/route-pool-reference` | deleted | Routes that name a pool | Route and admitted move | The step that settles or ends the route |
| `register/pool-class` | stays | Placement class of a pool | One per pool | Never |
| `register/pool-class-balance` | overwritten | Tenure and move intent of a class | One per class | Never |
| `register/genesis-database` | overwritten | Commissioning of a named database | One per genesis name | Never |
| `register/name` | deleted | State of a name in a pool | One per name | At disposal |
| `register/name-binding` | deleted | Birth of a named database | One per database | At disposal |
| `register/name-index` | deleted | Names of a database | One per name | At disposal |
| `register/declared-loss` | deleted | Evidence of a declared loss | One per lost database | With the birth record. RTDB never deletes the birth record of a lost database, so this row stays in practice. |
| `register/dropped` | deleted | Evidence of a drop | One per dropped database | `collect_drop_record`, after the retention window |
| `register/terminal-seal` | deleted | Evidence of a terminal seal | Decision to end a database | At disposal. The selected one stays. |
| `register/ended-database` | stays | End of a database | One per disposed database | Never, so that an owner who asks years later learns it |
| `register/unborn-birth` | stays | A birth that ended before its database was born | One per such birth | Never |
| `register/quarantine` | deleted | State of an equivocation incident | One per database | At disposal |
| `register/quarantine-evidence` | stays | Evidence of an incident | One per incident | Never |
| `register/member` | deleted | A node process | Start of a node | Its clean stop. A crash leaves it, see above. |
| `register/control-members` | overwritten | Roster of the control processes | One per cell | An expired lease goes at the next write of the roster |
| `register/membership-log` | deleted | Changes of the membership | Change of a member or its lease | `retire_membership`, below the published summary |
| `register/membership-view` | deleted | Checkpoint of the membership | 64 changes | `retire_membership`, below the published summary |
| `register/membership-summary` | overwritten | Head of the membership | One per pool | Never |
| `register/member-account` | overwritten | Account that issues certificates of members | One per cell account | Never |
| `register/due-report` | deleted | What a database last reported as due | One per pool and database, written again with each report | At disposal, in its last pool and in each former pool that a name of it leads to. A move leaves the row until then. A report that was sent before the end can land after the deletion, and then one small row stays, unless a report comes again. Nothing decides by it. It holds ids, times and log positions, and no name or value of the customer. |
| `register/due-time` | deleted | Dues by time | Reported due | The due runner, once the report has moved past it |
| `register/due-shards` | overwritten | Division of the dues | One per pool | Never |
| `register/due-item` | deleted | A due that is being worked on | Fired due | The due runner, once the due is done |
| `register/row-due-fired` | deleted | Row deadlines that fired and nobody claimed | Fired row deadline | The claim, or the end of the database |
| `register/row-deadline-index` | deleted | Pages of the row deadlines of a database | Change of the deadline index | The sweep of pages that the head does not reach, and the end of the database |
| `register/receipt` | deleted | Receipt of an order to Control | Order | Control's sweep, after the receipt retention |
| `register/receipt-watermark` | overwritten | How far receipts have expired | One per pool | Never |
| `register/receipt-sweep` | overwritten | Place of the sweep over receipts | One per pool | Never |
| `register/lifecycle-retry` | unused | Receipt of a lifecycle retry | Nothing writes it since 2026-12-23 | The authority cut still reads it as evidence, and a cell from before can hold one. It goes with the next reset ([row 54](format-changes-before-first-data.md)). |
| `register/principal-receipt-birth` | deleted | First use of a retry key by a principal | Retry key | Control's sweep, below the floor |
| `register/principal-receipt-birth-floor` | overwritten | Floor of those births | One per cell | Never |
| `register/terminal-principal-revocation` | stays | Final revocation of a principal | One per revoked principal | Never |
| `register/fork-disposition` | deleted | Attachment or discard of a fork | Fork | The balancer, an hour after the attachment ended, or the end of the fork |
| `register/fork-staging` | deleted | Uploads of a fork under way | Fork | Its settlement, or the pass over expired attempts |
| `register/census-fence` | deleted | Lower bound of a census read | One per database | At disposal |
| `register/parked-seal` | deleted | Newest parked end | One per database, written at each park | At disposal |
| `register/pool-segment-hold` | deleted | Segments that a moved database left behind | Move between pools | Once the keepers gave the bytes up |
| `register/destroyed-keeper-store` | stays | An operator's word that a keeper's store is gone | Such a statement | Never |
| `register/grant-roots` | overwritten | Grant roots | One per cell | Never |
| `register/authority-cut` | overwritten | Authority cut and its closure | One per cell | Never |
| `register/founder-authority` | overwritten | Authority of a founder family | One per family | Never |
| `register/founder-trust` | overwritten | Trust in founders | One per cell | Never |
| `register/pool-signer` | overwritten | Signer slot of a pool | One per slot | Never |
| `register/pool-kek-order` | overwritten | Order to replace a key generation | Replaced generation | Never |
| `register/pool-clock-statement` | overwritten | What Control waits for before it deletes receipts | One per pool | Never |
| `register/served-log` | stays | That a node keeps logs of its own on the pool's keepers | Node ID, so one per ECS task | Another node of the pool deletes it once both logs are ended |
| `register/served-log-given-up` | stays | An operator's word that what an ended node's own logs held is given up | Such a statement | Never |
| `register/served-exit` | overwritten | The last node that ended itself because its served log was lost | One per pool | Never |
| `register/pool-domain` | stays | Storage domain of a pool | One per pool | Never |
| `register/domain-media` | deleted | Names of a domain's media | One per domain | `rtdb move-domain-media` deletes it and binds the new one |
| `register/fence-enrollment` | deleted | Enrollment of a database in a ledger | Database and ledger | At disposal |
| `register/fence-lineage` | overwritten | Current fence lineage and the sealed ones before it | One per installation. The row grows by one id for each sealed predecessor. | Never |
| `register/fence-installation` | overwritten | Admission of an installation | One per installation | Never |
| `register/fence-rebuild` | overwritten | Progress of a rebuild | One per installation | Never |
| `register/reservation-limits` | overwritten | Limits of reservations | One per cell | Never |
| `register/region-import` | overwritten | Claims of an import after a regional loss | Imported database | Never |
| `register/store-admission` | overwritten | Builds that may write | One per cell | Never |

## Recovery witness

The witness has no call that deletes.
A row marked `stays` is therefore there for good, and so is what it names.

| Name | State | What | Written per | Ended by, and on what beat |
| --- | --- | --- | --- | --- |
| `witness/cell` | overwritten | Newest barrier of a cell | One per cell | Never |
| `witness/buckets` | overwritten | Bucket pages of a cell | Fixed number per cell | Never |
| `witness/family-tip` | overwritten | Newest revision of a key family | One per family | Never |
| `witness/family` | stays | A revision of a key family | Revision | Never |
| `witness/publication` | overwritten | Newest cut that a writer published | Database and writer epoch | Never. A new epoch adds a row. |
| `witness/barrier` | stays | A recovery barrier | Recovery pass | Never |
| `witness/manifest` | stays | Manifest of a barrier | Recovery pass | Never |
| `witness/part` | stays | Part of a record that exceeds one item | Large record | Never |
| `witness/tenure` | stays | Writer tenure that an image rests on | Tenure and certified end | Never |
| `witness/parked` | stays | Certificate of a parked end | Certified park | Never |
| `witness/exposure` | stays | A source exposed by a regional loss | Lost database | Never |

## Outside these declarations

These names are built by hand, so the check does not see them.

| Name | What | Written per | Ended by |
| --- | --- | --- | --- |
| `log/<database>/segments/` | Recovery history: a manifest and chunks | 16 log records per chunk | Below the history floor |
| Index of the seal archive | One manifest per database, written again for each pack of 256 records | One per database | It shrinks below the archive's own bound, which follows the history floor |
| `terminal/` and `terminal-seal/` | Decision and seal that end a log | One per ended database | At disposal |
| `masking-mark/` | Mark that covers the entries of an erase ledger | One per ledger | Stays, because it tells an empty ledger from a lost one |
| `registers/rtdb/keepers/<domain>/<database>/evidence/<digest>` | The evidence of an End, and the seal that a suspension keeps, each named by its content | One per distinct suspended cut, one per End, and one per refused attempt of either | The disposal of the database, except the one that its last head names. So one small object stays for each ended database, beside its head. A head that stops naming one does not delete it, because the same cut can be suspended again and give the same digest, and a late delete would remove an object that a head names. |
| `registers/rtdb/keepers/<domain>/<database>/seal-preparations` | Cuts prepared for a park or a resume | One per database. A published seal removes the older entries. | Nothing deletes the object |
| `registers/rtdb/keepers/<domain>/<database>/installed-keepers`, a directory and its pages | Members of the installed segments | One directory per database, and one page for up to 32 segments. An emptied page is used again. | Nothing deletes the objects |
| `registers/rtdb/keepers/<domain>/<database>/held-votes` | Open votes kept before a fence | One per database, with at most 16 segments | Nothing deletes the object |
| `head/<domain>/` for a database that was never born | Tombstone that no birth can follow | One per reservation that was retired before its birth | Never. A late birth would find an empty slot without it. |
| Key service rows, and `custody/v1/` in the other region | Keyrings, their heads and their tombstones | Database, publication and segment | A punctured key leaves its tombstone |
