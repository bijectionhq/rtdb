# W2 LF15-retire-trace

- SHA: `b6c429cd0d4bcd9ec68e118a31d06d02c0f08486`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 109.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import pathlib, subprocess
assert not pathlib.Path("verification/recovery_trace.py").exists()
old = subprocess.run(["git", "grep", "-l", "-F", "recovery_trace.py", "--", ".", ":!verification/kernel", ":!verification/results", ":!verification/rtdb/OWNERS.tsv"], capture_output=True, text=True)
assert old.returncode == 1, old.stdout + old.stderr
subprocess.run(["git", "grep", "-q", "-F", "exe rtdb-tracecheck", "--", "verification/README.adoc"], check=True)
print("The active documentation points to rtdb-tracecheck and executable consumers have no Python checker references.")'` (.): exit 0

Result: PASS
