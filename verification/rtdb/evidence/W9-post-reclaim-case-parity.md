# W9 post-reclaim-case-parity

- SHA: `94892c7fa3b5885ca29152e191a03cc087c174fb`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 38.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/run.py --check-case-list` (.): exit 1

Result: FAIL — command exited 1

The release dispatcher still reports the three missing typed replay routes.

- `lean-typed-replay-closure-baseline`
- `lean-typed-replay-closure-retain-expired-receipt-tries`
- `lean-typed-replay-closure-skip-first-checkpointless-block`

The separate clean W9 root gate passed the retired-name scan, inventory, and reference-manifest retirement check. The replay routes remain required until their composed controls have a checked port.
