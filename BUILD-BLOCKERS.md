# Rust build blockers

## Replica open needs a publication-keyring custody check

`rust/crates/replication/src/open.rs:328` fails with E0599 on `sealed_keys` and `page_keys`, and line 329 fails with E0609 on `Announce.keys`.
The associated test still constructs a generation inventory at lines 898 and 914.
`beb31f4c42` added the readiness check that each reachable sealing generation appears in the announcement, and `a2ee06b289` moved keyring identities into the units' headers.
Options are to verify reachable keyring membership as part of opening the root or to enforce it on each authenticated unit read and define which failures still prevent readiness.
