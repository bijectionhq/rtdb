# Rust build blockers

## Native local recovery still asserts a retired checkpoint flag

`rust/crates/node/tests/native.rs:2363` fails with E0599 because `ReplicaBody::BlockBoundary` was removed.
`92ff6052f2` added the assertion that the wire record's `deferred_checkpoint` flag matches the local segment setting.
`520339532e` moved recovery to flush cuts and published roots, and `d90bf7cfbc` removed the block-boundary wire record.
The local segment setting remains in storage batching, which the current flush path does not use.
Decide whether to add segmented publication to the current flush contract or cover storage batching separately and verify root publication, term continuity, and replay in the recovery test.
