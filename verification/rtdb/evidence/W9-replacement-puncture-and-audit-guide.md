# W9 replacement-puncture-and-audit-guide

- SHA: `bc3607ec18b838d8558bf6078b9ce813d59e033a`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 33.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
sources = {
    "dfc48dc5d25bb47b2aa330ea6076708a6ba9665e": ("rust/crates/db/src/domain/erasure.rs", "fn replaced_erasures"),
    "0e9d74ea2ddb7cefeacff8411335bd7c54c75bf0": ("rust/crates/index/src/footprint.rs", "fn successor_pages"),
    "6ce81a28107cc6d49e15ff4a0b711d2887a90c85": ("rust/crates/db/src/multi/tests/erasure.rs", "rtdb.multi/erase-audit-failed"),
}
for rev, (path, token) in sources.items():
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
    assert rev in guide
    assert token in subprocess.check_output(["git", "show", f"{rev}:{path}"], text=True), rev
assert "every object exclusive to the erasing subtree" in guide
assert "on page zero" in guide and "targeted audit must pass" in guide
assert "live data-page keys" in guide
print("Checked the object inventory, page-zero successor, terminal audit refusal and remaining footer control.")'` (.): exit 0

Result: PASS
