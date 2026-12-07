# Reclamation subsystem

Spec: [reclamation.allium](../../spec/reclamation.allium) · Lean namespace: `RTDB.Reclamation` · Crates: `rtdb-reclaim`, `rtdb-erasure`.

## Scope and invariants

`rtdb-reclaim` is a pure decision kernel computing reachability, orphan/retired-artefact collection verdicts, two-phase disposed fork-leaf birth release (`BirthReleaseCheck`), and disposal verdicts; `rtdb-erasure` executes physical erasure, page patching, collection, and generation-series destruction through `KeyRetirement<CondemnedSeries>`.
Custody groups and per-group keys are application concerns outside RTDB (cross-pass X13).

## Exact census and first moments

Each database keeps a versioned `CensusRegister` of at most 64 key-prefix groups and `BoundedAdd` counters plus an exact ungrouped remainder; writer quarantine is the sole unknown census state.
For every exact census quantity `S`, RTDB maintains its first moment `M = sum(delta_S * commit_ts) mod 2^128` using keeper-witnessed `commit_ts` (never bitemporal system time), continuous across erase, restore, mask, park, move, and suspend, with `as_of` fencing later commits.
Under SHARD-v1, each shard tracks its owned places, splits keep historical moments on the giver while starting the receiver at zero, and merges sum both quantities and moments modulo `2^128`.
