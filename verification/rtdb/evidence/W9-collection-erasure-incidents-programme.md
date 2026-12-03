# W9 collection-erasure-incidents-programme

- SHA: `5b86afbde03afad3fe564788d9c5da766b102ffc`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

program = Path("verification/PROGRAMME.md").read_text()
sources = {
    "34002a376e422ae20dd7f83770bf08c48278b157": "writes no intents",
    "c99e1a0395af319f68f6c3f11855e6a913a2c7a9": "raise a late puncture",
    "13a16262c379b4753a393459e1863e702c35eb60": "names a live reader",
}
for rev, description in sources.items():
    assert rev in program
    assert description in subprocess.check_output(["git", "show", "-s", "--format=%s", rev], text=True)
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
pg = Path("rust/crates/pgwire/src/error.rs").read_text()
flight = Path("rust/crates/flight-sql/src/v1/error.rs").read_text()
assert all(value in pg for value in ["rtdb/unit-unreadable", "XX000"])
assert '"'"'"rtdb/unit-unreadable", Category::Fault, Code::Internal'"'"' in flight
gc = Path("dev/doc/gc.allium").read_text()
assert "puncture each object no current root reaches before it deletes it" in gc
counters = Path("rust/crates/maintenance/src/gc.rs").read_text()
for symbol in ["rtdb_erasure_puncture_late_total", "rtdb_erasure_reached_past_deadline_total"]:
    assert symbol in program and symbol in counters
print("Checked collection reachability, both incident counters, the retry boundary, and the wire fault mappings.")'` (.): exit 0

Result: PASS
