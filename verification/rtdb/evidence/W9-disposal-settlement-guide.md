# W9 disposal-settlement-guide

- SHA: `a229a42db5efbc7e8d5320af18edb62c4d5b848a`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 50.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; collection = Path("rust/crates/db/src/domain/collection.rs").read_text(); disposed = collection.split("pub async fn collect_disposed(", 1)[1].split("async fn disposal_pending(", 1)[0]; sweep = collection.split("async fn sweep_disposed(", 1)[1].split("pub fn drift(", 1)[0]; agent = Path("rust/crates/multi/src/agent.rs").read_text(); settlement = agent.split("async fn settle(", 1)[1]; assert "DisposalProgress::Gone" in disposed and "walk.finish()" not in disposed and "unit-keys/" not in sweep; assert "catalog.fold().sealed_keys().chain(catalog.fold().page_keys())" in collection and "reachable.insert(unit_key_object(key)?)" in collection; assert "Ok(DisposalProgress::Gone)" in settlement and "self.table.delete_if(&Key::due" in settlement; proof = Path("verification/rtdb/RTDB/System/Assumptions/ErasureSettlement.lean").read_text(); assert "theorem terminal_disposal_completion_uses_committed_revisions" in proof and "theorem terminal_disposal_refuses_a_key_without_a_ledger_commit" in proof; print("Checked the disposal status, generation reachability, due-item settlement and terminal receipt proof references")'` (.): exit 0

Result: PASS
