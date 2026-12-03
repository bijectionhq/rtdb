# W9 scoped-receipt-coordinate-guide

- SHA: `f9c0179f97feb2476349eba6c16c2aeaa6945274`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 66.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
assert "A scoped receipt carries the projected basis and logical system time" in guide
assert "off-scope batch advances the underlying journal time" in guide
contract = Path("dev/doc/rtdb-v1.allium").read_text()
assert "A scoped receipt carries the basis and system time of the admitted projection." in contract
serving = Path("rust/crates/replication/src/serving.rs").read_text()
current = serving.split("pub async fn project_scoped_receipt(", 1)[1].split("\nfn ", 1)[0]
assert "receipt.basis = Basis::new" in current and "receipt.system_time =" not in current
legacy = subprocess.check_output(["git", "show", "da844dbc01^:rust/crates/tx/src/transact.rs"], text=True)
assert "receipt.system_time = cut.system_time;" in legacy
subprocess.run(["git", "merge-base", "--is-ancestor", "6a62c8b4dd", "HEAD"], check=True)
print("The scoped receipt guide records the difference between the current basis change and the specified time projection.")'` (.): exit 0

Result: PASS
