# W2 simulation-dst-graph

- SHA: `aa3b05686594c297266ac7d71f6f3d6f50129b00`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import subprocess; tree = lambda feature: subprocess.check_output(["cargo", "tree", "--locked", "-p", "rtdb-simulation", "--features=" + feature, "-e", "features", "--depth", "1"], cwd="rust", text=True); plain, dst = tree(""), tree("dst"); expected = ("rtdb-flight-sql feature \"dst\"", "rtdb-journal-logkeeper feature \"dst\"", "serde_json feature"); assert all(name in dst for name in expected); assert all(name not in plain for name in ("rtdb-flight-sql feature", "rtdb-journal-logkeeper feature", "serde_json feature")); print(dst)'` (.): exit 0

Result: PASS
