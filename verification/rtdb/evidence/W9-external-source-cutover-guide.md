# W9 external-source-cutover-guide

- SHA: `130afe0216c8fd63d7835927a3d48d622d409132`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 74.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
def revision(repo, commit):
    root = Path.home() / "code" / repo
    subprocess.run(["git", "-C", root, "merge-base", "--is-ancestor", commit, "origin/main"], check=True)
    return root
bijection = revision("bijection", "e82244fb748effaf887bd79b82b2814e393c114b")
store = subprocess.check_output(["git", "-C", bijection, "ls-tree", "-r", "--name-only", "e82244fb748", "--", "crates/rtdb"], text=True)
assert "crates/rtdb/src/store_v1/" not in store and "crates/rtdb/src/client.rs" in store
revision("logkeeper", "beebf19acba363c6c9552100e1754897796a0b6d")
revision("logkeeper", "e685143afad3b9a589731ca1e8f5a3e15a67f618")
src = lambda path: Path(path).read_text()
assert "978bc8c8eb8398e5ee8724abc07050c3ada99f19" in src("rust/Cargo.toml")
assert "fn last_masking(view: &View) -> Lsn {\n    view.head\n}" in src("rust/crates/journal-logkeeper/src/lib.rs")
assert "keeps the `rtdb.store.v1` server until Bijection W7 S10" in src("verification/kernel/DECISIONS.md")
assert "mod read_reply;" in src("rust/crates/flight-sql/src/v1/store.rs")
print("Checked both upstream cutovers, the deployed keeper pin, J33 and the retained Store reader")'` (.): exit 0

Result: PASS
