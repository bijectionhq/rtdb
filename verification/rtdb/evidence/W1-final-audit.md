# W1 final-audit

- SHA: `95024b73c6514b192a835f358b748fc1cdaa07af`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-types --features= --lib kernel` (rust): exit 0
  - Tests passed: 4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-types --no-default-features --features= --lib kernel` (rust): exit 0
  - Tests passed: 4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-types --features= --lib timed_journal_cutoff_requires_positive_time_and_nonzero_certificate` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import sys; sys.path.insert(0, "verification/rtdb"); from audit_axioms import PACKAGE, imports, lean_tokens, reachable; sources = {".".join(path.relative_to(PACKAGE).with_suffix("").parts): list(imports(list(lean_tokens(path.read_text())))) for path in [PACKAGE / "RTDB.lean", *(PACKAGE / "RTDB").rglob("*.lean")]}; missing = set(sources) - {"RTDB"} - reachable("RTDB", sources); assert not missing, sorted(missing); print(f"Imported all {len(sources) - 1} package modules")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import subprocess, sys; from pathlib import Path; sys.path.insert(0, "verification/rtdb"); from check_inventory import inventory; source = "rust/crates/types/src/journal_evidence.rs"; rows = [row for row in inventory().values() if row["path"] == source]; assert len(rows) == 1 and rows[0]["state"] == "retired", rows; assert not Path(source).exists(); result = subprocess.run(["git", "grep", "-l", "-w", "-e", "journal_evidence", "-e", "journal_frame_matches", "-e", "valid_journal_cutoff", "--", ".", ":!verification/kernel", ":!verification/rtdb/inventory.tsv", ":!verification/rtdb/evidence", ":!verification/results"], capture_output=True, text=True); assert result.returncode == 1, result.stdout + result.stderr; print("E34d source and active references are absent")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Core RTDB` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w1-core/verification/rtdb/audit_axioms.py --module RTDB` (verification/rtdb): exit 0

Result: PASS
