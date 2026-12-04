# W9 keeper-pin-and-scoped-receipt-guides

- SHA: `c79a048c6196581bdcac4dacf197e8b1df959806`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc dev/doc/rtdb-multi-writer-driven.md verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

keeper = "f598fd5b7f7c0a12616c63607ac6f2fcc3716624"
upstream = Path.home() / "code/logkeeper"
subprocess.run(["git", "-C", upstream, "merge-base", "--is-ancestor", keeper, "origin/main"], check=True)
for path in ("rust/Cargo.toml", "rust/Cargo.lock", "rust/crates/logkeeper/Cargo.toml"):
    assert keeper in Path(path).read_text(), path
history = subprocess.check_output([
    "git", "-C", upstream, "rev-parse", "06678a90:history/src/proof.rs", f"{keeper}:history/src/proof.rs",
], text=True).splitlines()
assert len(history) == 2 and history[0] == history[1]
log = subprocess.check_output(["git", "-C", upstream, "show", f"{keeper}:src/stream/log/mod.rs"], text=True)
assert "Witnessed::zones(&Witnessed::inliers(&answers)) >= QUORUM" in log
assert "orphan_base < floor" in log
moved = "b72bd6a0cc1e889fcaa69293d5692e40a4712c3c"
adapter = subprocess.check_output(
    ["git", "show", f"{moved}:rust/crates/logkeeper/src/log/logkeeper.rs"], text=True
)
assert "E::Moved { current } => LogError::Moved { current: Box::new(versioned(*current)) }" in adapter
receipt = Path("verification/rtdb/evidence/W11-submit-receipt-database.md").read_text()
assert "9afb7008577f3dd88657bc13087a7802d7ebf69f" in receipt
assert "Worktree changes: none" in receipt and "Tests passed: 1" in receipt and "Result: PASS" in receipt
assert moved in Path("dev/doc/rtdb-multi-writer-driven.md").read_text()
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert keeper[:8] in guide and "W11-submit-receipt-database.md" in guide
print("Checked the workspace pin, unchanged inclusion source, witness filter, Moved mapping and landed Submit control.")
'` (.): exit 0

Result: PASS
