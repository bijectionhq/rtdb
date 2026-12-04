# W9 shared-parent-root-cache-guide

- SHA: `bdfd51eafee17a87f8a4307c5e14a51f6d0d7024`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 39.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

rev = "e496bebb1436d06737125f6805fcf009feb21527"
subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert rev in guide and "load the pinned parent root before its first seal" in guide
cell = subprocess.check_output(["git", "show", f"{rev}:rust/crates/multi/src/cell.rs"], text=True)
tests = subprocess.check_output(["git", "show", f"{rev}:rust/crates/multi/src/cell/tests.rs"], text=True)
assert "log.set_root_fetch(self.parent_roots.clone())" in cell
start = tests.index("async fn the_pool_log_uses_the_shared_parent_root_cache_for_fork_adoption")
end = tests.index("#[tokio::test]", start)
fixture = tests[start:end]
steps = ("adopt().await.unwrap_err(), LogError::RootUnavailable", "roots.remember", "let born = adopt().await.unwrap()", "log.seal(child", "genesis.base, Lsn(1)")
indexes = [fixture.index(step) for step in steps]
assert indexes == sorted(indexes)
adapter = Path("rust/crates/logkeeper/evidence/parent-root-fetch.md").read_text()
assert "Worktree changes: none" in adapter and "Result: PASS" in adapter
assert "cap: self.prev.through" in Path("rust/crates/db/src/multi/fork.rs").read_text()
print("Checked the shared cache source, the ordered fixture assertions, the earlier adapter receipt and the current cap binding.")'` (.): exit 0

Result: PASS
