# W9 pinned-keeper-mask-and-cap-guide

- SHA: `4a65a308498d0e9fe243695ad8a2cb6cf08b8d75`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 76.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
def source(path): return Path(path).read_text()
pin = "e685143afad3b9a589731ca1e8f5a3e15a67f618"
subprocess.run(["git", "merge-base", "--is-ancestor", "af67238d745691559fa1a2d3b2edd27d735d8210", "HEAD"], check=True)
assert pin in source("rust/Cargo.toml") and pin in source("rust/Cargo.lock")
adapter = source("rust/crates/journal-logkeeper/src/lib.rs")
assert "last_masking: view.last_masking" in adapter and "ended: view.ended" in adapter and "records: Vec<Record>" in adapter
assert "cap: basis.cap" in source("rust/crates/multi/src/application/lifecycle.rs")
probe = source("rust/crates/db/src/multi.rs").split("impl ExactQuorumHeadProbe {", 1)[1].split("pub struct QuorumHead", 1)[0]
assert "self.stream.head_lin()" in probe and "head.last_masking.0" in probe and "head.ended" not in probe
confirmed = source("rust/crates/db/src/multi/read_fence.rs").split("async fn confirm_linearizable", 1)[1].split("async fn", 1)[0]
assert "if head.ended" in confirmed and "Anomaly::gone" in confirmed
print("Checked the landed keeper pin, typed mask and genesis cap wiring, and exact probe terminality gap")'` (.): exit 0

Result: PASS
