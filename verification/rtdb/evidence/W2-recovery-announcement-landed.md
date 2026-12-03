# W2 recovery-announcement-landed

- SHA: `950e2290f858ac2e1ac9c864c5f42d23990038a8`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 79.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-replication --features= --lib -- recovery_announcement_ retained_suffix_after_trim intake_resume_applies_an_external_coordinate_only_once admission_acknowledgement_confirms` (rust): exit 0
  - Tests passed: 6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized cmp /tmp/r-w2-announcement-trim-landed.jsonl /tmp/r-w2-landed-shell-recovery-cache-recheck.jsonl` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-allium-compare.py /tmp/r-w2-allium-skills.KwYDwn/allium '950e2290f858ac2e1ac9c864c5f42d23990038a8~3'` (.): exit 0

Result: PASS
