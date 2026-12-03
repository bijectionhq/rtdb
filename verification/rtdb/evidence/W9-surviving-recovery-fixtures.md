# W9 surviving-recovery-fixtures

- SHA: `1f3db223825ed0b79120aec6ac7787da3f7e646e`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 30.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import ast; from pathlib import Path; tree = ast.parse(Path("verification/run.py").read_text()); runner = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "verify_recovery_conformance"); tests = ast.literal_eval(next(node.value for node in runner.body if isinstance(node, ast.Assign) and node.targets[0].id == "tests")); sources = [Path(f"rust/crates/conformance/tests/{name}.rs").read_text() for name in ("node_faults", "recovery")]; assert len(tests) == 4 and all(sum(f"fn {name}(" in source for source in sources) == 1 for name in tests)'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/run.py --check-case-list` (.): exit 0

Result: PASS
