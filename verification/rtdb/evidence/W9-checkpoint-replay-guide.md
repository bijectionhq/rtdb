# W9 checkpoint-replay-guide

- SHA: `38ceab7295439870d8150a6ceafad9a48a1691e9`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-recovery-properties.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

readiness = "verification/rtdb/RTDB/Recovery/Readiness.lean"
install = "verification/rtdb/RTDB/Recovery/Install.lean"
cursor = "verification/rtdb/RTDB/Recovery/Cursor.lean"
evidence = "verification/rtdb/evidence/W2-fold-audit-lean.md"
guide = Path("dev/doc/rtdb-recovery-properties.md").read_text()
ports = {
    readiness: ("theorem activated_writer_uses_replayed_image",),
    install: ("theorem replay_suffix_from_checkpoint", "theorem certified_checkpoint_with_retried_delivery", "theorem snapshot_reply_is_at_the_requested_basis"),
    cursor: ("theorem replay_exact",),
    evidence: ("Worktree changes: none", "Result: PASS"),
}
for target, witnesses in ports.items():
    text = Path(target).read_text()
    assert f"](../../{target})" in guide and all(witness in text for witness in witnesses), target
old = "verification/multi/lean/CheckpointReplay.lean"
revision = "a7a44125330237fa4c55f53a841b4cdaf8bf28cd"
assert len([line for line in guide.splitlines() if old in line]) == 1
assert f"blob/{revision}/{old}" in guide
subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
old_source = subprocess.check_output(["git", "show", f"{revision}:{old}"], text=True)
for witness in ("restored_replay_preserves_transaction_history", "replay_keeps_a_new_compaction"):
    assert f"theorem {witness}" in old_source, witness
print("Verified exact replay, read and activation ports, plus the two earlier cutoff laws in the pinned archive.")'` (.): exit 0

Result: PASS
