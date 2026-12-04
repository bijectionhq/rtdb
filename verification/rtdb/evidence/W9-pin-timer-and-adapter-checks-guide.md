# W9 pin-timer-and-adapter-checks-guide

- SHA: `5ff3ad012deb412d1349b6c6d28541118cad5033`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash dev/lint-vocabulary.sh` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py dev/doc/rtdb-kernel-guarantees.adoc dev/doc/rtdb-multi-writer-driven.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

writer = Path("dev/doc/rtdb-multi-writer-driven.md").read_text()
guide = Path("dev/doc/rtdb-kernel-guarantees.adoc").read_text()
sources = {
    "6f3fd10f8e23e5be2277a9013b03ff5565eeb092": (writer, "rust/crates/multi/src/cell/timers.rs", "if time.lo > expires_us"),
    "6d165ea926c42ebb28812e6152ef361c9cb0c455": (writer, "rust/crates/multi/src/cell/lifecycle.rs", "pub async fn end"),
    "bc190b2c3ec2465fb220c8cfbff5ecfa4a1eb344": (guide, "rust/crates/multi/src/agent/admission.rs", "rtdb_db::lineage_of"),
}
for rev, (doc, path, needle) in sources.items():
    subprocess.run(["git", "merge-base", "--is-ancestor", rev, "origin/main"], check=True)
    assert rev in doc
    assert needle in subprocess.check_output(["git", "show", f"{rev}:{path}"], text=True), rev
assert "corrected lower bound" in writer and "retain the marker" in writer
for file, target in (
    ("rust/crates/logkeeper/evidence/ideal-logkeeper.md", "602f1fb1e767915300b381e89697dc5e0f2d4b9b"),
    ("verification/rtdb/evidence/EG-W1-2b-agent-root-mount.md", "e496bebb1436d06737125f6805fcf009feb21527"),
):
    receipt = Path(file).read_text()
    assert file in guide
    assert target in receipt and "Worktree changes: none" in receipt and "Result: PASS" in receipt
    subprocess.run(["git", "merge-base", "--is-ancestor", target, "origin/main"], check=True)
assert "after the parent advances and a new process starts with an empty cache" in guide
print("Checked the pin timer and shared lineage source, the earlier root-cache receipt, and the Format 50 adapter checks.")'` (.): exit 0

Result: PASS
