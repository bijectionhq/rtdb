# W9 receipt-expiry-docs

- SHA: `5a462a42a2d4daa5b7ebb6655da7e4dfb5bed8e4`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 58.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py verification/PROGRAMME.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

resolver = Path("rust/crates/tx/src/transact/adapter_resolve.rs").read_text()
tests = Path("rust/crates/db/src/multi/tests/adapter.rs").read_text()
guide = Path("verification/PROGRAMME.md").read_text()
assert "ADAPTER_RECEIPT_RETENTION.min(history_window)" in resolver
assert "from_secs(24 * 3600)" in resolver
assert "lo.0 >= time.0.saturating_add(retention)" in resolver
assert "view.meta().witnessed_lo()" in resolver
assert "a_retry_after_its_receipt_expired_is_refused_rather_than_applied_again" in tests
assert "preserve an expired verdict across a history-window widening" in guide
subprocess.run(["git", "merge-base", "--is-ancestor", "c8da9200fc", "HEAD"], check=True)
print("Receipt expiry duration, folded witness source and required widening case resolve.")'` (.): exit 0

Result: PASS
