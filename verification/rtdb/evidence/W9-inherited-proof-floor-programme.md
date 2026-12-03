# W9 inherited-proof-floor-programme

- SHA: `73d04b79e9c132091077688aba6e51f10baaeca9`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 65.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

program = Path("verification/PROGRAMME.md").read_text()
upstream = Path.home() / "code/logkeeper"
pinned = "82749f98786dd659b2a463194e593b1642a8db1f"
newer = "166e34298bf2bb28300071963be117d0553c6613"
def show(revision, path):
    return subprocess.check_output(["git", "-C", upstream, "show", f"{revision}:{path}"], text=True)

assert pinned in Path("rust/Cargo.lock").read_text()
assert "logkeeper/proof/v5" in show(pinned, "history/src/proof.rs")
assert "proof version 5" in program and "Proof version 11" in program and newer in program
assert "logkeeper/proof/v11" in show(newer, "history/src/proof.rs")
contract = show(newer, "docs/endgame/CONTRACT.md")
assert "refuses a record below `floor` (`HistoryWindow`)" in contract
assert "The parent'"'"'s current head is never" in contract
assert "same journal coordinates as the proof, using the fork'"'"'s position mapping" in program
assert "a retained frame exactly at that floor" in program
assert Path("dev/doc/rtdb-kernel-guarantees.adoc").is_file()
subprocess.run(["git", "-C", upstream, "merge-base", "--is-ancestor", newer, "origin/main"], check=True)
print("Checked the pinned proof version, the successor floor contract, and the two boundary cases.")'` (.): exit 0

Result: PASS
