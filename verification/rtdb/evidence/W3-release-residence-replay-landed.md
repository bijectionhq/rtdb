# W3 release-residence-replay-landed

- SHA: `99053590b4e147856ff8b3fecb212f19c3f7926e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 46.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-check-reclaim-release-replay.py landed` (.): exit 0

Result: PASS

The release dispatcher checked all 43 registered authored cases from `verification/cases/tla-ResidenceCompositionReplay.json` at this revision.
Each case used `verification/tla/RTDBReclaimReplay.tla` with `verification/tla/RTDBReclaim.tla`.
The 31 authority cases used the archived `ResidenceProjection.lean` and `ResidenceProjectionMain.lean` sources from the same commit with Lean 4.36.0.
The 12 base cases supplied their recorded tuples directly.
All five accepted traces completed. All 38 refusal cases stopped at their declared cursor.
The seven projection controls failed at their declared observations.
The release wrapper ran the pinned TLC 1.7.4 jar (`936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`) with Temurin Java 21.
