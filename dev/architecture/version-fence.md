# Version fence

Every stored object and every connection names its format and version before the bytes that depend on it.
A reader compares that name first and refuses anything else.
There is no reader for an unnamed layout, and a changed layout takes the next version in the same commit.

This page lists each format, what opens it and where it is checked.
It was made by reading the source on 2026-12-23. It is not generated, and no checker keeps it complete.

## The fence at the opening

Every base of a log names the fold encoder that wrote it, and a build with another encoder refuses the base with `rtdb/fold-encoder` before it seals the head ([history](history.md#recovery-and-restore)).
The refusal says that the data is whole, and names the two ways on: a build of that encoder, or a new database.
Some records lie beside the log and are read much later, as the fork list by an erase.
A change that stops reading the stored form of such a record advances the encoder too, so the database is refused at its opening and not days later.

## Tags

A new format takes a tag from [`rtdb_value::format_tag`](../../rust/crates/value/src/format_tag.rs): an ASCII name and version ended by its only NUL byte.
`named` refuses to compile a tag of another shape, and `body` is the one way past it.
The Verus area `format_tag` shows that a stored body reads back whole, that two different tags never open the same bytes, and that a shorter object is refused.
The shell `format-tags` binds each reader below to its tag.

| Object | Tag | Reader | On mismatch |
| --- | --- | --- | --- |
| Durable local family | `rtdb/typed-memory/durable-family/v17` | `typed-memory` `FamilyDirectory::open` | Invalid data before decryption |
| Segment evidence | `rtdb/evidence-terminal/v1`, `rtdb/evidence-fence-seal/v1` | `log` `kept_evidence`, `ScopedHeadRegisters::evidence` | `Corrupted` |
| Seal preparations | `rtdb/seal-preparations/v1` | `log` `seal_preparations::read_preparations` | malformed register |
| Head slot of a database retired before its birth | `rtdb/unborn-head/v1` | `history` `UnbornFenceReceipt::decode` | malformed register |
| Unpublished head | `rtdb/birth-gate/v1` | `log` `birth_gate::open_gate` | malformed register |
| Inactive annex slot | `rtdb/birth-slot/v1` | `log` `birth_gate::finish_birth` | malformed register |
| Installed keeper directory | `rtdb/installed-keepers/v8` | `log` `installed_keepers::pages` directory | malformed register |
| Installed keeper page | `rtdb/installed-keepers-page/v4` | `log` `installed_keepers::pages::tree::Directory::load` | malformed register |
| Object admission register | `rtdb/object-admission/v1` | `unit-store` `Admission::read` | `ConflictingObject`. A pass does not read a register of the settled size, so a later version whose tag has the same length must give no other state a body of one byte |
| Held-answer fence | `rtdb/witness-fence/v1` | `unit-store` `WitnessFence::decode` | `CorruptUnit` |
| Erase entry and its pages | `rtdb/erase-entry/v1`, `rtdb/erase-page/v1` | `erase-ledger` `decode_entry`, `open_page` | `ERASE_LEDGER` |
| Filter and pages of a run of closed units | `rtdb/closed-units-filter/v1`, `rtdb/closed-units-page/v1` | `erase-ledger` `closed_units::Run::{read_filter, read_page}` | `ERASE_LEDGER` |
| Erase retirement and its head | `rtdb/erase-retirement/v1`, `rtdb/erase-retirement-head/v1` | `erase-ledger` `retirement::{decode, observed_head}` | invalid retirement |
| Erase progress | `rtdb/erase-progress/v1` | `erasure` `progress::verify_and_decode` | `ERASE_PROGRESS` |
| Erase metadata patch | `rtdb/erase-metadata-patch/v1` | `erasure` `Replacement::decode` | corrupt patch |
| Upload token | `rtdb/<leaf>-upload/v1` for the leaves `azure`, `fs`, `gcs`, `memory` and `s3` | `blob` `UploadToken::body` | invalid upload token |
| Fork upload token | `rtdb/<leaf>-fork-upload/v1` for the same leaves | `blob` `ForkUploadToken::body` | invalid fork handle |
| Scan fragment | `rtdb/scan-fragment/v1` | `query-scan` `ScanFragment::decode_wire` | `FRAGMENT_DECODE` |
| Retirement and orphan scan positions, retirement directory | `LKSCAN` 1, then the scan | Logkeeper `MaintenanceCursor::decode`, `read_directory_position`; `log` `put_cursor` and `put_directory` store nothing else | the position is not used |
| Restore version pointer | `rtdb/restore-version/v1` | `reclaim-ledger` `receipt_seals::restore_marker` | malformed seal pack |

A fork upload token is kept in the `fork-staging` register, so an attempt that was staged before the tags cannot be drained.
Only tests were found to call the codec of a scan fragment.
The other node evaluates its predicates, so once a host sends fragments, a change of what a predicate answers takes a new tag.
The names of a segment evidence object and a progress record digest the tag with the body.
The layout of a scan position is Logkeeper's, and RTDB writes and checks it only through Logkeeper's functions.
A retirement directory in the earlier layout is replaced on the next turn.
A database's own position in that layout is never read or replaced, so each process scans that database from its own place until the database is created again.

## Formats with their own version

| Object | Version | Crate and check |
| --- | --- | --- |
| Head | `rtdb/head-current/v3`, `rtdb/head-pending/v2` | `log` `scoped_head/evidence.rs`, `scoped_head/restore.rs` |
| Head annex | `rtdb/head-annex/v11`, at most 4096 bytes; every other tag refused; no bytes is the empty annex | `log` `head_annex.rs` |
| Standing, held votes | `rtdb/standing/v5`, `rtdb/held-votes/v1` | `log` `standing.rs`, `held_votes.rs` |
| Recovery segment | `rtdb/recovery-segment/v2` | `log` `recovery_history/segments.rs` |
| Terminal register, memo | 6, 1 | `log` `terminal_register.rs`, `terminal_memo.rs` |
| Log record | `RTDB-RECORD`, frame header 10, entry schema 18 | `log` `segment_log`, `history` `frame_header.rs`, `entry/wire.rs` |
| Seal pack, seal index | `RTDB-SEALS` 5, `RTDB-SEAL-INDEX` 3, whose other versions are `rtdb/seal-index-format` | `log` `seal_pack/header.rs`, `reclaim-ledger` `seal_archive.rs` |
| Restore opening, receipt, stamped head, give-up | 1, `RTDB-RESTORED` 6, `RTDB-STAMPED-HEAD` 1, `RTDB-RESTORE-GIVEN-UP` 1 | `log`, `writer` `pipeline/restore.rs` |
| Root object | frame 2, root 23, catalog page 32, census snapshot 3 | `fold-persisted` `durable_roots`, `catalog/pages` |
| Cold manifest | `RCM1` 4 | `catalog` `cold_manifest.rs` |
| Unit segments, unit sets | `RSI1`, `RUS1` | `catalog` `unit_segments.rs`, `unit_set.rs` |
| Data files | `PAR1`, `ARROW1` | `format` `magic.rs`, Verus area `data_format` |
| Page directory | `RTDBDIR1`, `RTDBDIR2`, `RTDBDIR3` | `format` `page_directory.rs` |
| Run index | `RTDBIDX1`, `RTDBIDX2` | `format` `run_index.rs` |
| Entity history, timelines, time series, copied pages | `RTDBHST2`, `RTDBTL01`, `RTDBTS04`, `RTDBCOW2` | `format` |
| Encoded columns, compact batches | `ALP1`, `DOD1`, `RTCS` 1 | `format` |
| Index section, vector router | `rtdbix` 5, `RTDBROUTER` 1 | `index` `section.rs`, `router.rs` |
| Sealed frames, sealed records | `RTDBF` 1, `RTDBR` 1 | `seal` `frames.rs`, `record.rs` |
| Keyring, pool lineage key, key bucket | 3, `RLP1`, `rtdb/key/v1` and `rtdb/key-destroyed/v1` | `keys` |
| Lineage manifest, historical edges, fork root | 10, 3, 2 | `lineage` `lineage/body/stored.rs`, `custody.rs` |
| Fence slot, fence lease, lost mark, owed erase, disposal | 5, 2, 1, 4, 3 | `lineage` |
| Family birth, replaced region, destroyed region | 3, 2, 2 | `lineage` `birth_records.rs` |
| Root register | 7 | `reclaim-ledger` `collection.rs`, before the codec runs |
| Retirement, segment retirement, keeper release, lease | 1, 5, 2, 1 | `reclaim-ledger` `collection` |
| Staged payload custody | 3, checked before any field, otherwise `rtdb/staged-payload-format` | `reclaim-ledger` `staged_payload.rs` |
| Control-plane registers | `format` of the register envelope, checked before the value | `store` `decode_envelope`, `decode_value` |
| Purge receipts, masking marks | the same envelope, 1 | `log` `terminal_register::read` |
| Due queue, fired dues, row deadlines | the same envelope, one number for each value type | `cell-due`, `row-deadlines` |
| Independent database checkpoint | `RTDBKPR1` | `typed-memory` `LocalDatabase::open` |
| Embedded image root, sealed image | `rtdb/embedded/root/v1`, `rtdb/embedded/image/v1`, as the bound context of the seal | `embedded` `images.rs` |
| Embedded segment opening | `rtdb/embedded/opening/v1` | `embedded` `record.rs` |
| Memory snapshot | `RTDBTMEM` 18, `RTDBTFUL` 19 | `typed-memory` `snapshot.rs` |
| Linked family image | `RTDBFAMS` 15 | `typed-memory` `Families::from_full_snapshot_bytes` |
| Portable session | 1 | `session` `portable.rs` |
| Local read cache | `RDC2` | `read-tiers` `disk_cache.rs` |
| Aligned rows | `RTDBAF01` | `value` `aligned.rs` |

A segment retirement and a keeper release are JSON objects whose `format` is compared after the parse, which refuses unknown fields, and before any other field is used.
A page directory and a run index accept each listed version by its own magic.

## Values inside a versioned object

These bytes have no version of their own. The object that holds them has one, and a change to them raises it.

| Value | Holder |
| --- | --- |
| Catalog page bodies | root object |
| Sealed birth, sealed frame, record payload | head, log record |
| Fork wire, staging parts | root object, log record |
| Keeper cursor token (`cell` `logkeeper_logs.rs`) | pool feed position |

## Connections

| Connection | Version |
| --- | --- |
| Cell peers | protocol string `rtdb.peer.cell.v2`, compared before the frame is decoded |
| Gossip | `rtdb.peer.gossip.v4`, compared before the frame is decoded |
| TLS services | ALPN `rtdb-maintenance/1`, `rtdb-adapter/1`, `rtdb-pool-http2/1`, `rtdb-idle-owner/1`, `rtdb-membership/4`, `rtdb-jobs/1`, `rtdb-cache/1` |
| gRPC | the package in the method path: `rtdb.data.v1`, `rtdb.cell.v1`, `rtdb.peer.v1` and the others in `rust/proto` |
| Pool feed position | `rtdb/pool-feed-pos/v1`, `rtdb/pool-feed-pos/v2` |
