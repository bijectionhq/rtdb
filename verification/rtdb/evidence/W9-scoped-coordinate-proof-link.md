# W9 scoped-coordinate-proof-link

- SHA: `3f2f0ec2c72720db62eb7ba0383d206513f78418`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 64.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert "W4-scoped-coordinate-laws-landed.md[Scoped coordinate audit]" in guide
evidence = Path("verification/rtdb/evidence/W4-scoped-coordinate-laws-landed.md").read_text()
assert "Worktree changes: none" in evidence and "Result: PASS" in evidence
visibility = Path("verification/rtdb/RTDB/Read/Visibility.lean").read_text()
assert "theorem projected_coordinates_preserved_across_hidden_interval" in visibility
for revision in ("9793b991ed", "e45b273fd9"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("The scoped receipt guide cites the clean proof of both coordinates across hidden batches.")'` (.): exit 0

Result: PASS
