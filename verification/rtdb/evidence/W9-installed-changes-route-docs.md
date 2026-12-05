# W9 installed-changes-route-docs

- SHA: `2effb147bbbbbad04855ff5a39ef75e2a641f605`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 51.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

server = Path("rust/crates/server/src/runtime.rs").read_text()
flight = Path("rust/crates/adapter/src/flight.rs").read_text()
changes = Path("rust/crates/session/src/feeds/adapter_changes.rs").read_text()
programme = Path("verification/PROGRAMME.md").read_text()
assert "NodeChanges" in server
assert "cap > request.after || request.after >= at" in flight
assert "Restored { cap: mark.position, at: mark.at, cap_time }" in changes
assert "when the requested \u0060through\u0060 is earlier than the marker" in programme
assert "\u0060marker ≤ through\u0060" not in programme
for revision in ("c645c3621f635db519a75b32703550da4042fc3a", "4d2876eb3b"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Registered Changes and its typed restore boundary match the guide.")'` (.): exit 0

Result: PASS
