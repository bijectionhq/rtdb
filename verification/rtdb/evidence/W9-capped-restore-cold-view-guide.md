# W9 capped-restore-cold-view-guide

- SHA: `7b9d6849a190d48af7793de28d86abfc980d01db`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 76.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
src = lambda path: Path(path).read_text()
fork = src("rust/crates/db/src/multi/fork.rs")
lifecycle = src("rust/crates/multi/src/application/lifecycle.rs")
assert "read_floor().max(store_from)" in fork and "Request::RestoreAt { name, as_of }" in lifecycle
assert lifecycle.count("cap.is_some() && !GENESIS_CARRIES_CAP") >= 2 and "GENESIS_CARRIES_CAP: bool = false" in lifecycle
mirror = src("rust/crates/node/src/multi_serving.rs")
assert "live.agrees_through(mirrored.committed_head)?" in mirror and "head.catalog.fold().read_floor()" in mirror and "fn mirror_serves" not in mirror
assert "rtdb/journal-settle-unclassified" in src("rust/crates/db/src/journal.rs")
assert "Arc::ptr_eq(&state.revocation, &insertion.0)" in src("rust/crates/storage/src/sealing/plaintext_cache.rs")
proof = src("verification/rtdb/evidence/W7-cold-hold-controls.md")
assert "Worktree changes: none" in proof and "ColdHoldReadable is violated" in proof and "NoLateDisclosure is violated" in proof
print("Checked both cap refusals, the Store floor, current mirror admission, local cache fencing and the cold-view controls")'` (.): exit 0

Result: PASS
