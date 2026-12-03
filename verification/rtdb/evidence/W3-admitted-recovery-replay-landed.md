# W3 admitted-recovery-replay-landed

- SHA: `9422267d96b0dd9b435a6bcecb0332f42b9a8355`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-check-reclaim-release-replay.py landed` (.): exit 0

Result: PASS
The release driver used the tracked `RTDBReclaim.tla` and `RTDBReclaimReplay.tla` in the detached checkout.
The run had no `RECLAIM_REPLAY_DRAFT` overlay.
The dispatcher passed 43 authored TLC cases and seven exact projection refusals.
