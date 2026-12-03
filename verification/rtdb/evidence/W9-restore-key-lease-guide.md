# W9 restore-key-lease-guide

- SHA: `79eb16bf1f334ee0520a135cdd062e88e3febc7b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 69.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
src = lambda path: Path(path).read_text()
assert Path("dev/doc/control-plane-cutover.md").is_file()
assert "restorable: None" in src("rust/crates/multi/src/agent.rs")
assert "pub restorable: Option<Vec<RestorePoint>>" in src("rust/crates/multi/src/application/port.rs")
assert "store_holds: Map<[u8; 16], StoreHeld>" in src("rust/crates/index/src/fold_meta.rs")
assert "head.meta.oldest_store_hold_floor()" in src("rust/crates/db/src/replay.rs")
deadline = src("rust/crates/index/src/fold_meta/erasure.rs")
assert "Duration::from_secs(10)" in deadline and "UNIT_KEY_LEASE.saturating_add(ERASURE_DESTROY_MARGIN)" in deadline
assert "Duration::from_secs(30)" in src("rust/crates/storage/src/sealing/unit_keys.rs")
assert "lease.expires = lease.expires.min(*unreadable_by)" in src("rust/crates/storage/src/reclaim/key_ledger.rs")
cache = src("rust/crates/storage/src/sealing/plaintext_cache.rs")
assert cache.index("self.lookup(key)?") < cache.index("keys.lease(tag.generation).await")
assert "self.evict_generation(tag.generation)" in cache
print("Checked restore response, checkpointed hold floors, key lease lead and cap, and cache renewal and eviction source")'` (.): exit 0

Result: PASS
