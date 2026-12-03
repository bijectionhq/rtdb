# W2 bounded-cargo-resolution

- SHA: `d0e5bf2a5a92558dc946f6028d73be9efc6f62a1`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 44.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import subprocess, sys; subprocess.run(sys.argv[1:], cwd="rust", check=True)' cargo tree --locked --offline -p rtdb-replication --features checkpoint-bench --depth 0` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import subprocess, sys; subprocess.run(sys.argv[1:], cwd="rust", check=True)' cargo tree --locked --offline -p rtdb-trie --features= --depth 0` (.): exit 0

Result: PASS
