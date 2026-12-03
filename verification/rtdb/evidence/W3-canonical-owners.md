# W3 canonical-owners

- SHA: `48d0a9cf1d174fc5df6e7ca6913d0aae137af667`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 24.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/gc.allium rust/crates/crypt/src/aad.rs rust/crates/crypt/src/envelope.rs rust/crates/crypt/src/framed_key.rs rust/crates/crypt/src/key_table.rs rust/crates/crypt/src/lib.rs rust/crates/crypt/src/service.rs rust/crates/keystore-file/src/provider.rs rust/crates/keystore-file/src/slot.rs rust/crates/maintenance/src/allocation.rs rust/crates/maintenance/src/gc.rs rust/crates/reclaim/src/classify.rs rust/crates/reclaim/src/edges.rs rust/crates/reclaim/src/erase.rs rust/crates/reclaim/src/grant.rs rust/crates/reclaim/src/graph.rs rust/crates/reclaim/src/image.rs rust/crates/reclaim/src/name.rs rust/crates/reclaim/src/state.rs rust/crates/reclaim/src/step.rs rust/crates/reclaim/tests/kernel.rs rust/crates/storage/src/reclaim/allocate.rs rust/crates/storage/src/reclaim/erase.rs rust/crates/storage/src/reclaim/image.rs rust/crates/storage/src/reclaim/ledger/authenticated.rs rust/crates/storage/src/reclaim/names.rs rust/crates/storage/src/reclaim/trace.rs verification/verus/envelope/area.json verification/verus/envelope/proof.rs` (.): exit 0

Result: PASS

The checked path list comes from candidate `ecbf317b09`.
The registry assigned nine paths to r-w3-reclaim, twelve to r-w7-erase and eight to r-w3-storage.
The joint revision composes the three explicitly authored owner patches.
