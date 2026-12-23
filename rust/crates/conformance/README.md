# Typed engine conformance

Bijection can depend on `rtdb-conformance` at a pinned RTDB Git revision.
`vectors` returns the C1–C7 corpus as setup batches followed by typed operations and expected outcomes.
Implement `Runner` and call `run` for each vector to exercise the same contract against another typed engine client.
The runner supplies a fresh parent or the corpus's own tables in an empty scratch database.
`DATABASE_END_VECTORS` holds signed statements of how a database ended, for a verifier that is not written in Rust.
Such a statement says what one pool states, and it is no permission to delete.
The crate also exports the complete refusal catalogue, including refusals that need injected clock, history or receipt states.

The [RTDB workflow](../../../.github/workflows/rtdb.yml) runs the memory suite and refusal coverage checks with the workspace tests.
The manually dispatched [hosted workflow](../../../.github/workflows/typed-conformance.yml) asks Atlas to admit the signed native adapter case and supply its private fixture descriptor.
The fixture's database credential must allow unrestricted reads, schema and row submits, erasure, fork, attach, reads of the attached child and raising the parent's history floor.
Atlas owns the upstream TLS connection, the disposable cell and cleanup.
The hosted cases cover the owner-counter contract, read request byte envelopes, and the placement scope, owner and lineage of pending dues, which have no embedded counterpart.
The Bijection Store contract runs the fork retention vector once on the shared parent, where an earlier fork would change the observed floor.

Run `cargo test --locked -p rtdb-acceptance --test family_conformance` for the five hosted binding and family cases.
The acceptance harness assembles a disposable cell with a founder, a local child and a child in a second pool.
It binds a signed capability chain to the TLS client and routes the Data calls through cell ingress.
These cases use their own family so they do not add birth pins to the shared Atlas parent.
