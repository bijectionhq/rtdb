# BranchIndex replay of a Root Store put

An ordinary untimed Store append lowers its admitted binary key and value to a write on `main/store.entries` at the assigned `BranchCut`.
The ordered replay path supplies the decoded effect to a private `BranchIndex` candidate advanced to the receipt's exact incarnation, position and system time.
The write appends one `(generation, event)` to the specified branch, table and key's history.
[Store resolution and publication](../rust/crates/tx/src/transact.rs), [replay handoff](../rust/crates/db/src/replay.rs), [BranchIndex write](../rust/crates/index/src/branches.rs).

The source-loaded Lean model checks that an ordinary put preserves the exact event data and table generation, leaves every other address's event history intact, and refuses a different event cut or ordered record position.
For two valid puts at the same address in one ordered group, their original order is retained and the second is the exact local winner.
The replay induction preserves the history of any address absent from the whole effect list.
The existing ordered-effect and per-row readback proofs supply their own guarantees about calling the transition and comparing the resulting row.
[Lean model](lean/BranchIndexStorePut.lean.in), [source projection and controls](lean/branch_index_store_put.py), [ordered publication](verus/retained_watch_publication/proof.rs), [exact row readback](verus/replayed_store_row/proof.rs).

Lean 4.35.0 checks eight general declarations and five witnesses.
Seven synthetic controls reject a changed event clock, a different branch, table or key, the wrong generation, reversed write history, and a different ordered position.

The projection assumes one ordinary non-custodied value, an existing branch and table generation, and exact decoded coordinates and bytes from the admitted transaction.
The model's maps project branch, table and key histories from the native immutable map and copy-on-write values.
It covers the local history and reader choice for the currently applied cut with a matching valid-time interval.
Catalogue creation, unrelated rollups, custody, other `BranchEffect` kinds and checkpoint conversion have their own obligations.
Logkeeper delivery and durability, installed recovery, codecs, the exact map and iterator implementation and full asynchronous replay correspondence remain open.
