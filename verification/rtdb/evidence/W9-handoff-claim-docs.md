# W9 handoff-claim-docs

- SHA: `9bbbd9284b30213b9c82463063824641b0262bbb`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 58.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

writer = Path("rust/crates/db/src/multi/adapter_submit.rs").read_text()
flight = Path("rust/crates/flight-sql/src/adapter.rs").read_text()
guarantees = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert "let version = self.seat.ok_or_else(no_writer)?.version.0" in writer
assert "let last_writer = self.stream.seat().ok_or_else(no_writer)?.segment.genesis.writer" in writer
assert "let successor = handed.version.checked_add(1)" in flight
assert "Some(bytes::Bytes::copy_from_slice(&handed.last_writer))" in flight
assert "competing head change before the planned move" in guarantees
subprocess.run(["git", "merge-base", "--is-ancestor", "44563e00e87aff9840cb3518a03b33f8cb833032", "HEAD"], check=True)
print("The handoff guide cites the landed head-version and departing-writer evidence.")'` (.): exit 0

Result: PASS
