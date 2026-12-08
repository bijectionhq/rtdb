# History subsystem

Spec: [history.allium](../../spec/history.allium) · Lean namespace: `RTDB.Core.History` · Crates: `rtdb-history`, `rtdb-format`, `rtdb-fold-core`, `rtdb-fold-persisted`.

## Scope and invariants

`rtdb-history` owns ordered entry sections, passive register contracts, canonical `SignedBirth` (created, forked, declared-loss), and authenticated `ForkFilterOpening` under domain-separated derived sub-salts (`salt_r` for restore openings, `salt_f` for fork-filter openings, never revealing the record salt).
`rtdb-format` owns per-family `Schema`/`SchemaId`/`SchemaAdmitted` framing, trie encodings, copy-on-write page decoding, and plaintext log record encoding.
`rtdb-fold-core` computes pure fold, temporal visibility, and erase-mask decisions; `rtdb-fold-persisted` applies them to `IndexHead` and `FoldMeta`.
`IndexHead` holds registers only.
The installed `HeadState` holds the rows it reads (`IndexRows`: the live index over the resident files of the folded catalog, and that catalog) beside the head at the same cut; a holder whose metadata runs ahead of the installed rows (speculation, a candidate, a staged or pending cut, a flush command, a shard's home, an image reader) holds a rowless head at its own cut.
`DbHead = Head<HostRegisters>` composes the index head with the host registers: the source register (rewound by the `SourceSection::Rewind` every restore entry carries), the census register (declaration history, a filtered fork's birth census and persisted census pages, deriving its tallies from the live rows `IndexHead` owns, which the fold driver recounts and installs through `DbHead::with_live`) and the SHARD-v1 placement map, which folds the frame's `Record::Shard` through `DbHead::fold_frame`.

## Recovery and restore

Recovery selects the newest complete published root image at or above `restorable_floor` and at or below `head`, installs that image, and replays the remaining suffix through a chain-verifying cursor so `fold(prefix) = install(image) ⊕ replay(suffix)`.
In-place restores chain via `RestoreLink` back to genesis or `restorable_floor`; cuts strictly inside `(cap, marker)` are refused with typed `Undone{marker, cap}`.
Under SHARD-v1, home-scope aligned replays switch to multiplexed on encountering another stream or stage-2 record, and every genesis frame is sealed at aligned offset 0 so `version == position` at birth.
A fork filter's canonical form is the compact JSON of its sorted (table, place selector, optional id range) entries, committed in the signed birth as `SHA-256("rtdb/fork-filter/v3\0" || salt_f || canonical_filter)`; the domain moved to v3 when byte-range filters were removed.
