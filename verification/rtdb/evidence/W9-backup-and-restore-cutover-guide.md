# W9 backup-and-restore-cutover-guide

- SHA: `c88a730617c5bf8b70345ff6dfb7a945f3872736`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 44.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
cutover = "700b42196acc6fedc69d28e6bf6079ca8cc77aee"
lineage = "590b60a9a839cc5815c637ffa7085652b2e49e00"
for rev in [cutover, lineage]:
    assert rev in guide
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
proto = Path("rust/proto/rtdb.admin.v1.proto").read_text()
assert "rpc ExportCheckpoint(" in proto
assert all(f"rpc {verb}(" not in proto for verb in ["RestoreDeployment", "ForkDeployment"])
assert not Path("rust/crates/node/src/node/default_restore.rs").is_file()
assert "Multi'"'"'s checkpoint export is a read lease" in guide
assert "rtdb/backup-erased{e}" in guide
assert "backup-erased{e}" in Path("verification/kernel/DECISIONS.md").read_text()
assert "born_as: ForkBirth?" in Path("dev/doc/gc.allium").read_text()
print("Checked the removed offline routes, retained Multi export, backup contract and declared-loss lineage.")'` (.): exit 0

Result: PASS
