# W9 post-r4-case-parity

- SHA: `7b2256bd47f09d86b5018bd2e1d5fc5f0d85fc02`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/run.py --check-case-list` (.): exit 1

Result: FAIL — command exited 1

The original case list still requires three removed registrations.

- `lean-typed-replay-closure-baseline`
- `lean-typed-replay-closure-retain-expired-receipt-tries`
- `lean-typed-replay-closure-skip-first-checkpointless-block`

The original controls checked exclusion of expired receipt dependencies and inclusion of the first position without a checkpoint.
Their replacements need those same observations under the retained root and suffix representation.
