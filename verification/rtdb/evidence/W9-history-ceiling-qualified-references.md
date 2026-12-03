# W9 history-ceiling-qualified-references

- SHA: `1ded45bb96a0227cfd92ff6dff1079e15f14ad86`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 65.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert "retains the earliest observed refusal cutoff for that exact inherited erasure" in guide
assert "The acknowledged deadline remains fixed on retry." in guide
receipt = "verification/rtdb/evidence/W7-inherited-sharing-scope-and-first-refusal.md"
assert receipt.removeprefix("verification/") in guide
evidence = Path(receipt).read_text()
assert "Worktree changes: none" in evidence and "Result: PASS" in evidence
assert "theorem taking_the_later_inherited_deadline_reopens_a_due_view" in Path("verification/rtdb/RTDB/Erase/Controls.lean").read_text()
for revision in ("e84c1a86a6", "8f9b87beb3"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Verified the documented established deadline, inherited refusal and their clean proof control.")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0

Result: PASS
