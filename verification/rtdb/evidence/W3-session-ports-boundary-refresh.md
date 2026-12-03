# W3 session-ports-boundary-refresh

- SHA: `9a903143417600dda758ffdb9190f562750d5506`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 42.0
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-reclaim --features= --test kernel session_miss_follows_replacement_coverage_and_recorded_retirement` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-adapter -p rtdb-storage --features=` (rust): exit 0

Result: PASS

The staged source under test is committed as `d464bd0382`.
The current boundary assertions cover a future cut while the suffix is live and ordinary release of the final session root.
The earlier full-width preview exercised the cache drain and shared-root cases.
Comparing its test blob `e2cc485cae595b43f578955975023127344f4fc6` to the same file at `d464bd0382` shows only the two new classifier assertions.
The `Classify.lean` source from `4bb6cd056c` matched the current classifier proof byte for byte with Git blob `b582c398e7c3587840a37e97dbc7b9b6219ac94a`.
