# W3 storage-retirements-absence-landed

- SHA: `47c4584f62ae1f619d40ca27023ceac0a4887321`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 27.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import subprocess; root = Path("rust/crates/storage/src"); assert all(not (root / name).exists() for name in ("classic_retirement.rs", "remote_read_drain.rs")); assert subprocess.run(["git", "grep", "-q", "-e", "close_classic_trie_admission", "-e", "with_read_drain", "-e", "close_read_admission", "--", "rust"]).returncode == 1'` (.): exit 0

Result: PASS
