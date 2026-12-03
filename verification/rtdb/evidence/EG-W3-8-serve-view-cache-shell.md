# EG-W3 8-serve-view-cache-shell

- SHA: `bf89baf0782731f9596119fa9f2dab70bcfb6ba6`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 46.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code 061c1b6870 HEAD -- verification/rtdb/shells/view-cache.json rust/crates/node/src/multi_serving.rs rust/crates/node/src/multi_serving/view_cache.rs rust/crates/node/src/serving/root_lease.rs rust/crates/node/src/serving/cut.rs` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py view-cache` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/rtdb/shells/view-cache.json` (.): exit 0
- The view-cache manifest and each checked source file match preflight `061c1b6870`.
- Four isolated source mutations were rejected in preflight: keeping the selected round in the monitor, bypassing the registered-root check, bypassing the statement residency lease check, and adding a plaintext `SnapshotCache`.
- Axioms: none. Runtime checks and the NC40 trace remain open.

Result: PASS
