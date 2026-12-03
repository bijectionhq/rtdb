# W9 history-and-ceiling-guide

- SHA: `1570f632543f592a0f512d738db84161124c6e7c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
import subprocess

root = Path("verification")
guide = (root / "README.adoc").read_text()
ports = {
    "rtdb/RTDB/Core/Temporal/Ref.lean": "def rows",
    "rtdb/RTDB/Repr/Temporal/Recency.lean": "theorem ordered_recency_shortcut_refines_full_fold",
    "rtdb/RTDB/Query/RankCutoff.lean": "theorem unread_tie_blocks_cutoff",
    "verus/temporal/area.json": "discard_span",
    "rtdb/evidence/W4-history-rank-controls-audit.md": "Result: PASS",
    "rtdb/evidence/W4-ceiling-area-audit.md": "Result: PASS",
}
for target, witness in ports.items():
    assert f"link:{target}[" in guide and witness in (root / target).read_text(), target
assert "`lean/History.lean` proves" not in guide and "The ceiling area checks" not in guide
relative = "../rtdb/RTDB/Core/Temporal/Laws.lean"
assert relative in (root / "kernel/3-temporal.md").read_text()
assert "theorem two_coordinates_needed" in (root / "kernel" / relative).read_text()
for revision in ("66da2ab298", "3cb81c0274", "da17e8b998"):
    subprocess.run(["git", "merge-base", "--is-ancestor", revision, "HEAD"], check=True)
print("The active guide resolves six checked replacement references, and the temporal design cites the maintained two-coordinate witness.")'` (.): exit 0

Result: PASS
