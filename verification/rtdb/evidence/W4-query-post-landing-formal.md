# W4 query-post-landing-formal

- SHA: `207b6f649325f0c42194dc91a1898ada149c1158`
- Host: `sachas-mini.home`
- Range: `df9a6a4750fbbd7000a450774e99a4406f9e9606^..207b6f649325f0c42194dc91a1898ada149c1158`
- Worktree changes: none
- free_disk_gib: 38.2
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area label_projection` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area rank_cutoff` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area search_member` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area search_visibility` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area search_windows` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import os, sys, tempfile; from pathlib import Path; from types import SimpleNamespace; sys.path.insert(0, "verification"); import run; scratch = tempfile.TemporaryDirectory(prefix="rtdb-rank-smt-"); root = Path(scratch.name); options = SimpleNamespace(z3=os.environ["RTDB_Z3"], evidence=root); run.verify_rank_bound(options, root); run.verify_rank_cutoff_order(options, root)'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c '
import os, subprocess, tempfile
from pathlib import Path
source = Path("verification/rtdb/RTDB/Read/Visibility.lean").read_text()
projection = "  evaluate (projectHistory allows history)"
assert source.count(projection) == 1
with tempfile.TemporaryDirectory(prefix="rtdb-query-nc38-") as temporary:
    root = Path(temporary)
    proof = root / "Visibility.lean"
    proof.write_text(source.replace(projection, "  evaluate (projectHistory (fun label => allows label || true) history)"))
    output = subprocess.run([os.environ["RTDB_LEAN"], "+" + os.environ["RTDB_LEAN_TOOLCHAIN"], "-DwarningAsError=true", proof.name], cwd=root, text=True, capture_output=True)
    print(output.stdout + output.stderr)
    assert output.returncode != 0 and "Visibility.lean:" in output.stdout + output.stderr
    assert "label_noninterference" in output.stdout + output.stderr
    assert "sorryAx" in output.stdout + output.stderr
'` (.): exit 1

Result: FAIL — command exited 1
