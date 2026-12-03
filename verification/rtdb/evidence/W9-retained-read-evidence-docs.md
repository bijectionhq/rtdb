# W9 retained-read-evidence-docs

- SHA: `94a8de212dc923dc0c497c0e1863e0d604d1c964`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 56.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

reader = Path("rust/crates/node/src/multi_serving.rs").read_text()
journal = Path("rust/crates/db/src/multi/adapter_submit.rs").read_text()
flight = Path("rust/crates/flight-sql/src/adapter.rs").read_text()
doc = Path("verification/PROGRAMME.md").read_text()
assert "adapter_frame_digest(position).await?" in reader
assert "lsn < state.journal_floor || lsn > state.head" in journal
assert "stored_frame_digest(&bytes)" in journal
assert all(anchor in flight for anchor in ("Anchor::Record", "Anchor::Genesis", "request.require_row_origins"))
assert "includes the ancestor'"'"'s database ID" in doc
subprocess.run(["git", "merge-base", "--is-ancestor", "4592ba014764fac4e1c1bab8c35f7047b8f05f9d", "HEAD"], check=True)
print("The Read guide cites the landed frame evidence and row-origin fields.")'` (.): exit 0

Result: PASS
