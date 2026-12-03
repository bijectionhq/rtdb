# W9 reclaim-sealing-erasure-redesign-guide

- SHA: `45c4b81169f9d99d415c4b3673958179d3bedd56`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 40.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess
def source(name): return Path(name).read_text()
for sha in ["0ed9cba9c8fdb092baef3ece56d3ab1bbe978c9b", "ecf40795e580d1e15162067a29911049783a4b9a", "0443d2eb8a80a58d3dd1d4e876e49c80af0b0cd6"]:
    subprocess.run(["git", "merge-base", "--is-ancestor", sha, "HEAD"], check=True)
assert "publication_handoff_preserves_live_files" in source("verification/rtdb/RTDB/Reclaim/Refines/Multi.lean")
assert "tenures_ended(tags" in source("rust/crates/db/src/domain/collection.rs")
assert Path("rust/crates/keyhome/src/lib.rs").is_file()
r7 = source("verification/redesign/R7-eraser.md")
assert "rtdb/erased-under-view" in r7 and "issuer and descendants" in r7 and "durable condemned-copy obligation" in r7
erasure = source("verification/kernel/6-erasure.md")
assert "lineage root" in erasure and "nothing in the engine reads or writes through them yet" in erasure
print("Checked the reclaim handoff, tag-based collector, standalone key home and scoped erasure handoff")'` (.): exit 0

Result: PASS
