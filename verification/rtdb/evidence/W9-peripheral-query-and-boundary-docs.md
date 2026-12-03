# W9 peripheral-query-and-boundary-docs

- SHA: `181224c87dac51578100352da55a6c8e43815712`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 54.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guarantees = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
pins = Path("rust/crates/index/src/fold_meta/pins.rs").read_text()
roots = Path("rust/crates/db/src/multi/roots.rs").read_text()
resolver = Path("rust/crates/tx/src/transact/adapter_resolve.rs").read_text()
assert "including when the requested upper bound precedes the marker" in guarantees
assert "witnessed_lo.is_none_or(|lo| lo < self.expires)" in pins
assert "a_loss_successors_birth_root_is_never_retired" in roots
assert "configured.min(history_window)" in resolver
for revision in ("c645c3621f", "6c34225bd0", "29d8595797"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Restore notification, hold expiry, loss birth and configured retention sources resolve.")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Query.All` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w9-retire-docs/verification/rtdb/audit_axioms.py --module RTDB.Query.All` (verification/rtdb): exit 0

Result: PASS

The `RTDB.Query.All` target completed 29 jobs, including the maintained delegated-scan proof.
The axiom audit inspected 3,199 declarations.
The documentation checks cover the restore reply, witnessed hold expiry, declared-loss birth and configured receipt retention.
