# W4 query-post-landing-nc38

- SHA: `207b6f649325f0c42194dc91a1898ada149c1158`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 28.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c '
import os, subprocess, tempfile
from pathlib import Path
source = Path("verification/rtdb/RTDB/Read/Visibility.lean").read_text()
projection = "  evaluate (projectHistory allows history)\n"
assert source.count(projection) == 1
with tempfile.TemporaryDirectory(prefix="rtdb-query-nc38-") as temporary:
    root = Path(temporary)
    proof = root / "Visibility.lean"
    proof.write_text(source.replace(projection, "  evaluate (projectHistory (fun label => allows label || true) history)\n"))
    output = subprocess.run([os.environ["RTDB_HEAVY"], os.environ["RTDB_LEAN"], "+" + os.environ["RTDB_LEAN_TOOLCHAIN"], "-DwarningAsError=true", proof.name], cwd=root, text=True, capture_output=True)
    print(output.stdout + output.stderr)
    assert output.returncode != 0 and "Visibility.lean:" in output.stdout + output.stderr
    assert "label_noninterference" in output.stdout + output.stderr
    assert "sorryAx" in output.stdout + output.stderr
'` (.): exit 0

Result: PASS
