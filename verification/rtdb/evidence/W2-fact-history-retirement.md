# W2 fact-history-retirement

- SHA: `754fe3598d77c82524fef590069d89a9f4d247f2`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 39.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import subprocess; path = Path("rust/crates/replication/src/fact_history.rs"); assert not path.exists(); assert subprocess.run(["git", "grep", "-q", "-e", "fact_history", "-e", "needs_census", "--", "rust/crates"]).returncode == 1'` (.): exit 0

Result: PASS
