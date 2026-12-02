# Live installation of an ordered effect group

This local Lean slice covers one ordinary, admitted `TransactionRecord::Tx` at the live `TransactState::publish` installation edge.
It uses the exact receipt and complete ordered effect vector supplied by replay.

`TransactState::apply_with_effects` captures the supplied vector by cloning it.
`TransactState::publish` clones the current index, advances that private candidate to the receipt cut, and records the optional Store reading there.
`publication::apply_effects` dispatches the supplied group against the candidate.
The enclosing `?` gates the live index assignment, receipt storage, and the returned publication on successful completion of the group.

The checked projection retains the entire prior index and receipt book when advance, Store reading preparation, or ordered effect dispatch returns an error.
A synthetic group reaches an accepted private prefix and then fails, leaving the old index and exact prior receipt entries in place and returning the failure.
On success the checked projection installs the terminal candidate, stores that receipt at its namespace and key, preserves every other receipt, and returns the original receipt and effect order.
Four controls reject exposing the prepared candidate early, storing the receipt early, installing the prepared snapshot after success, and omitting receipt storage after success.

The [source-loaded Verus dispatch and capture proof](verus/retained_watch_publication/proof.rs) supplies the dispatch premise.
Its complete result represents the full supplied sequence, and its error represents the first failing effect after its successful prefix.
The Lean projection checks the separate installation decision and leaves the effect implementation abstract.

The gate's success is defined by applying the vector it receives, so the exact original vector must already be supplied at this boundary.
The synthetic shortened-vector witness illustrates this premise with a shorter successful input and its corresponding shorter candidate.
Native index copy-on-write and per-effect correspondence, complete record decoding, async replay, durable receipt installation and the deployed runtime remain correspondence obligations.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/ordered_effect_publication.py \
  --lean /path/to/lean --output target/ordered-effect-publication
```
