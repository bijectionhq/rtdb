# W9 inherited-proof-and-handoff-docs

- SHA: `af51040b289381046e470909f029930441b35283`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 51.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
lifecycle = Path("rust/crates/multi/src/cell/lifecycle.rs").read_text()
assert "current.version == handed" in lifecycle
assert "writer == last_writer" in lifecycle
assert "pool move that preserves version identity" in guide
assert "changed parent-root control" in guide
subprocess.run(["git", "merge-base", "--is-ancestor", "2efe059672ebb315baa84b1732b3f54c0a30f912", "HEAD"], check=True)
keeper = Path.home() / "code/logkeeper"
for revision, path, required in (
    ("c2e5905e6410cbf9dacf81241e8b675be096d768", "docs/endgame/CONTRACT.md", "RootFetch"),
    ("82749f98786dd659b2a463194e593b1642a8db1f", "docs/endgame/CONTRACT.md", "version rises by one per CAS"),
):
    contract = subprocess.check_output(["git", "-C", str(keeper), "show", f"{revision}:{path}"], text=True)
    assert required in contract, required
print("The version-pinned claim, inherited proof and keeper-version citations resolve.")'` (.): exit 0

Result: PASS
