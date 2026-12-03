# Rust build blockers

## The descendant erasure deadline test needs a keyring-era entry point

`rust/crates/index/src/fold_meta/erasure.rs:118` and line 121 fail with E0599 because `a2ee06b289` removed `FoldMeta::adopt_erase_by` when the erase job replaced ancestor notices.
`a5bbe139dd` added this test to prove that a descendant cannot raise an inherited deadline.
Options are to exercise that deadline through the issuer's erase job over descendant roots or to define a bounded ledger-level test seam that proves the recorded deadline remains fixed across coverage passes.

## Replica open needs a publication-keyring custody check

`rust/crates/replication/src/open.rs:328` fails with E0599 on `sealed_keys` and `page_keys`, and line 329 fails with E0609 on `Announce.keys`.
The associated test still constructs a generation inventory at lines 898 and 914.
`beb31f4c42` added the readiness check that each reachable sealing generation appears in the announcement, and `a2ee06b289` moved keyring identities into the units' headers.
Options are to verify reachable keyring membership as part of opening the root or to enforce it on each authenticated unit read and define which failures still prevent readiness.
