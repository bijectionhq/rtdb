# W9 checked-root-adapter-evidence-docs

- SHA: `df9e12960d60984461cca1f0711d65bb42d0e651`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 46.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

relative = "rust/crates/journal-logkeeper/evidence/root-basis-adapter.md"
evidence = Path(relative).read_text()
guide = Path("verification/PROGRAMME.md").read_text()
assert evidence.count("Tests passed: 52") == 2
assert "Worktree changes: none" in evidence and "Result: PASS" in evidence
assert "82749f98786dd659b2a463194e593b1642a8db1f" in evidence
assert f"../{relative}" in guide
for revision in ("dc396cd11aff4aa2ccb5897b095bc070d40570d1", "94016d51d7c4f56ba3d260aa395c310de2b9145a"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("The guide points to 52 passing checks in each configuration on a clean landed pin.")'` (.): exit 0

Result: PASS
