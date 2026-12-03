# W9 ordered-removal-shell

- SHA: `c66f4acd067e95146285a601b2504af517a616c1`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 44.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B -c 'from pathlib import Path
import subprocess
import sys
sys.path.insert(0, "verification")
import run

run.verify_trie_removal_readback(Path.cwd())
runner = Path("verification/run.py").read_text()
assert "replication/src/driver/catalog_apply.rs" not in runner
assert "replication/src/driver/flush_cycle.rs" in runner
assert "verify_trie_removal_readback(source)" in runner
archive = "4659be2450e121c917bd809e69f3334223023730:rust/crates/replication/src/tests.rs"
assert "trie_removal_receipt_waits_for_the_installed_catalog_cut" in subprocess.check_output(["git", "show", archive], text=True)
'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lean +leanprover/lean4:v4.35.0 verification/rtdb/RTDB/Read/Ack.lean` (.): exit 0

Result: PASS
