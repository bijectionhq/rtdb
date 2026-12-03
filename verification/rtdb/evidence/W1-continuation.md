# W1 continuation

- SHA: `95c14e481b278529ac64938e220675032f48f8bc`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-types --features= --lib kernel` (rust): exit 0
  - Tests passed: 4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-types --no-default-features --features= --lib kernel` (rust): exit 0
  - Tests passed: 4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-types --no-default-features --features= --test kernel_dependencies kernel_dependency_profile_excludes_runtime_libraries` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import sys; sys.path.insert(0, "verification/rtdb"); from audit_axioms import PACKAGE, imports, lean_tokens, reachable; sources = {".".join(path.relative_to(PACKAGE).with_suffix("").parts): list(imports(list(lean_tokens(path.read_text())))) for path in [PACKAGE / "RTDB.lean", *(PACKAGE / "RTDB").rglob("*.lean")]}; missing = set(sources) - {"RTDB"} - reachable("RTDB", sources); assert not missing, sorted(missing); print(f"Imported all {len(sources) - 1} package modules")'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Core.Controls RTDB.Core RTDB` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T/rtdb-w1-continuation.MdCgtfXT/source/verification/rtdb/audit_axioms.py --module RTDB.Core.Controls --module RTDB` (verification/rtdb): exit 0

Result: PASS
