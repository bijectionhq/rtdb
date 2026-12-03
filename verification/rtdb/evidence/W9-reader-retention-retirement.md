# W9 reader-retention-retirement

- SHA: `b295a59f79c1f507b7c40f44e78cf9518b30f921`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 45.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh python3 -c 'from pathlib import Path
from types import SimpleNamespace
import subprocess
import sys
import tempfile

sys.path.insert(0, "verification")
import run
names = (
    "lean-reader-retention-baseline",
    "lean-reader-retention-serving-baseline",
    "lean-reader-retention-include-expiry",
    "lean-reader-retention-drop-on-close",
)
registered = {case["name"]: case for case in run.registered_cases()}
assert all(name in registered for name in names)
retired = Path("verification/lean/ReaderRetention.lean")
assert not retired.exists()
with Path("verification/rtdb/inventory.tsv").open() as source:
    import csv
    rows = [row for row in csv.DictReader(source, delimiter="\t") if row["path"] == retired.as_posix()]
assert len(rows) == 1 and rows[0]["state"] == "retired" and rows[0]["owner"] == "r-w9-retire-docs"
lean = Path.home() / ".elan/bin/lean"
with tempfile.TemporaryDirectory(prefix="rtdb-w9-reader-retention-") as temporary:
    work = Path(temporary)
    evidence = work / "evidence"
    evidence.mkdir()
    prefix = subprocess.check_output([lean, "+leanprover/lean4:v4.35.0", "--print-prefix"], text=True).strip()
    args = SimpleNamespace(lean=str(Path(prefix) / "bin/lean"), evidence=evidence)
    run.verify_registered(args, work, [registered[name] for name in names], "lean")
for revision in ("55e3925e5b", "4ed110a47d"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("Both maintained proofs and both inherited negative controls match their registered verdicts.")'` (.): exit 0

Result: PASS
