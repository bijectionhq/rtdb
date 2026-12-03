# W9 restore-fencing-and-group-coverage-guide

- SHA: `0b30dd681819ad588c310adb9bf51675998bfce0`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 71.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
def at(repo, commit, file):
    root = Path.home() / "code" / repo
    subprocess.run(["git", "-C", root, "merge-base", "--is-ancestor", commit, "origin/main"], check=True)
    return subprocess.check_output(["git", "-C", root, "show", commit + ":" + file], text=True)
assert "TK6-2" in at("bijection", "ba52ab120ef38c7d9cef003910b1ede5db60411a", "verification/kernel/DECISIONS.md")
assert "CC-D4-E1" in at("bijection", "69a1cf16f42ee826609d381c2fab96d17f0d56c0", "verification/kernel/DECISIONS.md")
assert "Storage.rebuildFrom cursor outcome" in at("bijection", "a9565884f85f6eb00361d1f3a02db7e452375a80", "verification/lean/Bijection/Laws/Lifecycle/Command.lean")
contract = at("logkeeper", "8c311e5bd24d77e3258d9b1e089c94f2343ed843", "docs/endgame/SPEC-r4-authority.md")
assert "R′.through = R.through + n" in contract and "R′.through + 1" in contract
decision = next(line for line in Path("verification/kernel/DECISIONS.md").read_text().splitlines() if line.startswith("| J33 |"))
assert "rtdb.store.v1" in decision and "server until Bijection W7 S10" in decision
assert "a_usable_member_keeps_its_artefact" in Path("verification/rtdb/RTDB/Reclaim/CheckpointReplayClosure.lean").read_text()
assert "grant_iff_unreachable" in Path("verification/rtdb/RTDB/Reclaim/Safety.lean").read_text()
assert Path("verification/cases/lean-GroupPublication.json").is_file() and Path("verification/lean/GroupPublication.lean").is_file()
removed = subprocess.check_output(["git", "show", "116a1d18f02b968eac8ddf727198dcc80de1ffa3", "--", "rust/crates/maintenance/src/gc.rs"], text=True)
assert "-fn published_artefact" in removed
assert "tenures_ended(tags" in Path("rust/crates/db/src/domain/collection.rs").read_text()
print("Checked Bijection restore fencing and D4, Cold seal coordinates, J33, tenure tags and retained GroupPublication coverage")'` (.): exit 0

Result: PASS
