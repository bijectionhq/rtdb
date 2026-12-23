# Base persisted-family carrier freeze

This is the input to the Finding 25 dispatch migration, taken from RTDB `15f93d7bc0ef10e17f8d588254faf998758083e2`.
The carrier table records which existing owner opens each section and the ordered evidence the migration must preserve or enforce.
The caller table identifies the paths that have to switch together.

## Carrier matrix

| Families | Existing carrier, source and presence | Refusal or control to preserve |
| --- | --- | --- |
| `Entry`, `SchemaAdmitted`, `Birth`, `ForkCatalog`, `ForkFilterOpening` | Fixed framing and signed birth kind. Created and empty-loss births have no inherited root; a fork opens the exact registered root and inherits its whole admission map. The eager declaration is ordered after birth. Every checkpoint head image has a complete admission snapshot, including an empty map. | Missing payload, duplicate section, duplicate declaration member and wrong ID width refuse at framing. An unavailable declared ID redirects with `BehindSchema`. An exact ordered repeat leaves the map unchanged. |
| `ForkPinned`, `ForkReleased`, `ForkMaterialized`, `Restored` | Ordered controls over the database lineage. The authenticated predecessor supplies enrollment and the controls keep the applicable pin, root, cap, floor and lineage evidence. `Restored` retains its census companion and original signed marker commitment including the commit instant. | Wrong lineage, missing evidence or a position or time mismatch retains its owner refusal. Keyless openings expose only their original public commitments and projections. |
| `HistoryPin`, `HistoryPinReleased`, `HistoryWindow`, `HistoryFloorRaised`, `Punctured`, `LineageMask` | Ordinary eager control sections. Named pins retain optional cursors. The mask requires its existing census evidence. Retention uses the checkpoint's own map and the exact pin or floor at the applicable position. | Current-family malformed payloads retain the owner anomaly. A valid frame and declaration do not make a malformed later section evidence of retirement. |
| `CatalogPublish`, `Removed`, `FlushCut`, `RootPublish`, `SketchesDropped` | Ordinary eager catalog controls. `FlushCut` freezes the applied root inputs. A singleton untimed `RootPublish` on a verified retained Beacon is the locator for startup with no admission basis. Ordinary replay uses the predecessor enrollment. | Keep catalog owner and exact top and fold digests, through-chain, extent and cut checks. Keep data Version, physical control coverage and publication LSN distinct. |
| `TxBatch`, `TableDefinitions`, `ScopedHoldEdit`, `RowAddresses`, `TextWriteUpdates` | Eager application batch with its owner companions in the same authenticated unit. Replay restores stored metadata from its owner sections and derives generation raises from the applied request. Only checkpoints carry `GenerationFloors`. Addresses keep the routed versus positioned or local-slot distinction. Text updates retain owner order. | An exact-ID malformed payload remains an owner anomaly. Keep original keyed receipt identity and occupied redacted receipts. |
| `TxBatch` (trust observation), `PrincipalRevocationCheckpoint` | The configured writer orders the separately enrolled checkpoint family before first use. The singleton batch carries only nonempty ordered same-cell terminal rows, on an untimed Beacon. The optional snapshot is written for nonempty state. | Keep the cell check and inclusive Version coverage. No request, application effect, application receipt or referenced objects comes from this carrier. |
| `StagingRootEdit`, `StagingRoot` | Eager edit and checkpoint families. Standalone Stage changes the directory at an ordered decision time, with an exclusive lease cutoff when leased. Standalone Abandon changes the root without a separate decision time. An expired lease can append a timed singleton carrying identical roots and advance only the publication clock. A committing batch or restore still carries its appropriate companion. An authenticated missing Stage snapshot is the canonical empty directory. | Preserve the predecessor CAS and exact decoding of both roots. Reject an untimed no-op, a regressed Stage time, or a separately timed edit paired with a transaction. An explicitly empty snapshot or malformed current payload retains its owner refusal. The partial Stage opening must carry the full root's identity, admission and reachability evidence before retirement or erasure can act. |
| `CensusRegisterEdit`, `CensusSnapshot`, `CensusFoldSnapshot`, `LiveRowsSnapshot` | The edit and positioned census evidence travel together. Restore and mask carriers use their required census evidence. Checkpoint live rows are required; the catalog also installs its authenticated census pages. | Preserve the owner checks for register identity, through-cut and coverage. |
| `SetGlobals`, `GlobalGenerations`, `OwnerCounterEdit`, `OwnerCounterSnapshot` | Same-unit enrollment comes from the exact qualifying edit in a committing `TxBatch`. Nonempty state emits its snapshot and the counter snapshot checks its through-Version and admission. | An orphan edit carries no authority. The installed declaration and optional empty state are separate facts. |
| `CustodyEdep`, `CustodyEdepHistory`, `EdepHeadRestore` | Same-unit custody enrollment is restricted to the committing batch, restore or stamped-restore Beacon. Inherited custody requires the exact genesis repeat from the registered image. Empty history is omitted. | A nonempty history requires the exact stamp and snapshot claims with through-coverage. Keep the stamp-marker order and cut. |
| `DedicatedTurnEdit`, `DedicatedTurnSnapshot`, `FenceEdits`, `FenceFloors` | Fixed base carriers. The turn edit is standalone or `Ended` with its batch and allowed companions. An empty turn register or empty fence floors are omitted. An admitted exact claim still belongs to the map. | A turn mixed with restore or the retired layout refuses. A supplied empty turn snapshot refuses. Keep fence namespace, incarnation and committing-batch checks. |
| `HeadCutSnapshot`, `HeadWitnessSnapshot`, `LineageSnapshot`, `DefinitionsSnapshot`, `RetentionSnapshot`, `ErasureSnapshot`, `CatalogHeadSnapshot`, `LiveRowsSnapshot` | Required when a checkpoint has a head image. Its authenticated admission map selects the current identity; the fixed checkpoint grammar also permits the original pre-enrollment basis. | Missing required snapshot is the fold owner's invalid snapshot outcome. The authenticated absent-head representation belongs to the catalog envelope. |
| `DecidedThrough` | Checkpoint snapshot only. It is written when the head knows the register. | An absent section leaves the register unknown, which ends no split and holds every linked child's birth cut. A section without a version refuses. |
| `IndexRows` | Checkpoint snapshot only. It is written by a filtered birth, and by a fork whose parent lacks index entries. | An absent section means whole index entries, except under a filtered birth census, where it means that they are missing and refuses an erase by unit. A section without its answer refuses. |
| `TextEpochsSnapshot`, `TextEraseCorrections`, `TextSamplePublished`, `RowAddressHistory`, `GroupedExpiryCarries` | Ordered text control and sample sections use their owners' enrollment and cuts. `TextEpochsSnapshot` may be absent only when unenrolled. Address and grouped-expiry snapshots have existing absent-state forms. | Supplied sections require their exact IDs and owner validation. Keep address ordering and coverage, partial text statistics, and canonical omission of empty address history. |
| Critical frame and record envelopes | The current v1 envelope and discriminator checks are fixed framing. | Retired tags 59 and 69/70 remain invalid framing. A structurally recognized unsupported extension retains its typed refusal. |

## Caller matrix

| Caller | Opening or write used at the freeze |
| --- | --- |
| Hosted composition and membership | `host::database_runtime::Installation`, `writer::Opener::read_schemas` and `cell::membership` derive capability advertisements and routing eligibility from `HeadExtension::inventory` and admitted-map readability. |
| Writer seat and append | `writer::pipeline::seat` opens the checked base or retained cold basis. `pipeline::writer` orders eager and configured revocation declarations. `append` and `submission` position and group writes, choose append classification, and settle keeper outcomes. `tx::log_entry` encodes canonical records, time and masking. |
| Frame verification, custody and agreement | `log::segment_log::commitment`, retained scan and frame read bind the keeper commitment. `writer::record_protection` opens at the authenticated address and checks header/body agreement. The fork filter and restore-opening routes project only their existing authenticated metadata. |
| Follower, live replay and takeover | `tx::follower` and `tx::replay::Committed::{read_head,read_through,make_resident,apply_log}` share the body, residency and fold. Writer recovery and `database::replica` consume their positioned state. |
| Retained and archived replay | `SegmentLog::read_retained_prefix` reads the bounded keeper suffix. `Committed::open` nominates the newest root and replays retained controls and receipts. Cut certification and archive replay still bind exact frame digests. |
| Full root selection and checkpoint | `fold_persisted::catalog::roots::{Catalogs,open}` and `HeadExtension` open the catalog and `DbHead`, using exact section identities and preserving distinct root coverage coordinates. |
| Retained fork, restore and loss | `durable_roots::retained`, `catalog::roots::{open_fork_basis,open_fork_birth}` and `Committed::from_cold` open the registered image. Writer fork, restore and lifecycle callers use the appropriate basis and custody. |
| Maintenance, retirement, erasure and collection | Writer flush and cut evidence publish and retire roots and segments. `catalog::retirement`, `erasure::passes::{erasure,collection}` and `BoundedCatalog::{staging_image,visit_staging_objects}` use the partial Stage image or traverse its objects. Their physical authority remains with the operation owner. |
| Embedded and candidate qualification | The embedded runtime and the future replacement qualification path must use the same carrier contract when their respective assembly and family witness land. |

## Descriptor and byte inputs

Git trees at the freeze pin all descriptor source bytes.

| Descriptor directory | Git tree |
| --- | --- |
| `rust/crates/history/proto` | `556fcbce88de51e69e66e5489e2f809c38ebfad9` |
| `rust/crates/fold-persisted/proto` | `96436e7b200b8c04afb47b40fe78c6092e4c6b61` |
| `rust/crates/tx/proto` | `3aaa223359d06f7eb67b1d4337b559a68f1f1d3d` |
| `rust/crates/format/proto` | `f153dc5b48800f413b634c38efa28aa819838629` |

`TxBatch` closes over `rows.proto`, `outcome.proto`, `owner_counters.proto`, the fence descriptors, and the full `registers.proto` closure.
`registers.proto` imports `retention.proto`, `erasure.proto` and the catalog chain `catalog.proto` → `publication.proto` → `trie.proto`.
The Stage snapshot and edit share `staging.proto`; Stage leaf units use `staging_part.proto`.
The address-history descriptor closes over `addresses.proto`.
The text epoch, write, erase and sample descriptors each close over their own file.
`FenceEdits` closes over `fence_edits.proto` and `fence_floors.proto`; `FenceFloors` uses the latter alone.
The pinned `FenceEdits` ID is `cfe47897661854eae22ed0dce43b35762bfbd6b87c50a3d63203eb7cacb95144`.
The pinned `FenceFloors` ID is `0b4c7c026411b7a1da853dfc79ecdec7e2e0ce16ee9a18ed5b480d990855d38e`.
The pinned eager `TxBatch` ID is `3491ffc0e970637df096be4abb5d7dc3a37d187433ad1502506d3825c1b30e97`.
The fixed `DedicatedTurnEdit` ID is the 32-byte `RTDB dedicated turn section v1\0\0`.
The committed Home capture tree is `bee6c5ac706861df510b42eea9501c1c58679cad`, with the unflushed, flushed, many-table and parked workloads.
The source-derived byte controls bind the following unchanged encoders to the frozen descriptor trees.

| Carrier | Byte and refusal control |
| --- | --- |
| Dedicated turn | Standalone `Ended` at sequence twelve has section bytes `080c1a00`. A zero sequence is invalid. The same turn can accompany a transaction, and a lapse with that batch refuses. |
| Trust-only batch | The singleton nonempty revocation vector is pinned in the Tx test with its current batch identity. Swapping the identity refuses with `BehindSchema`, and a companion section refuses under the transaction owner's carrier rule. |
| Ordered lease clock | At time forty the two empty roots and unbounded timing produce `0a0210001202100018502801`. Replaying preserves the root and advances the publication clock. The same unchanged-root edit with no time refuses, and the timed edit cannot accompany a transaction. |
| Reaction | A canonical withdrawal in the typed mutation uses its existing oneof tag, a sixteen-byte interest and what happens to work still owed. A withdrawal without either refuses. |
| Stored receipt | A keyed successful receipt pins the database cut, time, fingerprint and namespace. The canonical redacted form omits the fingerprint while preserving its key. A publication intent without a fingerprint refuses. |

The descriptor and fixture tree pins above come from source inspection.
The fixture tests are written against the frozen encodings and remain unrun. See [VERIFY-DEBT.md](../../VERIFY-DEBT.md) for executable qualification.
