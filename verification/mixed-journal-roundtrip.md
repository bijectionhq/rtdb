# Canonical journal roundtrip for a mixed Store close

This checks the RTDB mixed close at `9b8edee28c` and the Bijection Fact policy published in `7070f550c9a72cf3f9ebdf2138a3c409cce260e3`.
The RTDB mixed path records the complete `Op::StoreCloses` inside canonical request bytes in Store transaction record v14.
The v3 Fact-close request domain binds the audit-bearing positional policy, and the contained `StoreClose` enum distinguishes each Epoch and Fact.

The [mixed close schema](../rust/crates/tx/src/transact/address_close.rs) retains each source and ordered route list, the Epoch family token, and the Fact's logical ID and complete declaring policy. The [binary codec](../rust/crates/tx/src/transact/encoding.rs) uses bincode 1.3.3 default options. The proof loads the lockfile-matched bincode and Serde sources for positional schemas, variant indices and ordered vectors. The two `StoreClose` variants use the declaration-order tags 0 and 1. The model proves that the typed roundtrip preserves the complete sequence, each global close ordinal derived from it, and each policy commitment under the same commitment function.

At that revision the journal owner re-encodes the decoded request and compares its canonical bytes before accepting it.
It restores the raw Store reading from `admitted_at`, retaining the receipt's separate SQL time and original basis.
Replay computes the same fingerprint and reruns the original decision on the held predecessor.
The recomputed receipt and complete ordered effects must match before publication.
An exact retry returns the original receipt with its replay marker.
The live binding checks that the current replay decodes the transaction, applies it at its ordered position, and folds the recorded effects into the head. [Replay source](../rust/crates/tx/src/replay.rs) · [Transaction state](../rust/crates/tx/src/transact/state.rs)

The [source-loading check](lean/mixed_journal_roundtrip.py) uses verified local crate archives for bincode 1.3.3, Serde 1.0.229 and its core and derive packages, serde_json 1.0.154, and the selected SHA-2 0.10.9 dependency. It also checks the RTDB Store and journal Git pins. The model represents the codec as typed fields and exact tags with named scalar and whole-payload serialization premises. It assumes the same commitment function and exact digest binding. Cross-release JSON byte parity, generated or compiled codec execution, authentic journal delivery, complete atomic publication, installed state, and durable storage remain open. The [ordered effect supplier check](lean/ordered_effect_supplier.py) separately checks the retained envelope-to-apply projection.

The controls change variant order, canonical sequence order, canonical domain validation, raw clock restoration, receipt equality and effect equality. They operate on source copies and synthetic logical values.

Collect the [pinned Bijection policy file](https://github.com/bijectionhq/bijection/blob/7070f550c9a72cf3f9ebdf2138a3c409cce260e3/crates/store/src/address_epochs/fact_policy.rs) for `--bijection` and the six pinned crate archives for `--crate-cache`.

```text
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/mixed_journal_roundtrip.py --lean /path/to/lean --crate-cache /path/to/pinned-crate-archives --bijection /path/to/exact-bijection --output target/mixed-journal-roundtrip/check
```
