# W9 optimistic-resolution-guide-release

- SHA: `334375055f4d300053d9ae7810be857f1ddda2a4`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 45.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/README.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("verification/README.adoc").read_text()
assert "`tla/Resolution.tla`" not in guide
assert "Core/Resolve.lean[resolution laws]" in guide and "Core/Controls.lean[blind-publish control]" in guide
assert "theorem safe_resolution" in Path("verification/rtdb/RTDB/Core/Resolve.lean").read_text()
assert "theorem blind_resolution_loses_an_increment" in Path("verification/rtdb/RTDB/Core/Controls.lean").read_text()
evidence = Path("verification/rtdb/evidence/W1-LOG3-controls.md").read_text()
assert "Worktree changes: none" in evidence and "Result: PASS" in evidence
for revision in ("34ef82f408", "f794eacf75", "4299b509f1", "e6c895158a"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("The guide points to the checked serialized and validated laws and their blind-publish witness.")'` (.): exit 0

Result: PASS
