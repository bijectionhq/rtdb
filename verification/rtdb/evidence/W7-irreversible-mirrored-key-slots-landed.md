# W7 irreversible-mirrored-key-slots-landed

- SHA: `84de27172e7786df289acd71a2d5ce7871488684`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code a9659cdbb1 HEAD -- verification/rtdb` (.): exit 0

Result: PASS

## Lean proof and control

Lean ran on clean `a9659cdbb1d12ef3ac0da9ef2baf95f0b70e88ff` with the same `verification/rtdb` tree as the landed revision.
The shared tree is `b844e868c52580d72105dee3444950e820e18bd3`, reachable at `84de27172e:verification/rtdb`.
The build completed 41 jobs and the axiom audit checked 6,106 declarations.

- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w7-per-command-heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Erase` passed.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 audit_axioms.py --module RTDB.Erase` passed from `verification/rtdb`.

`destroyed_mirrors_reject_delayed_creation` proves the durability of both modeled slot tombstones under subsequent operations.
`separate_destroy_marker_leaves_an_admitted_create_able_to_publish` checks the marker decisions and the two successful writes to empty modeled slots.
The paused-provider runtime case is unverified.

- `verification/rtdb/RTDB/Erase/Keys.lean` at `3122fd043c2b587a35b357005b4a25b9c38697a0`
- `verification/rtdb/RTDB/Erase/Controls.lean` at `89552cadd9059a8c5bcb727cc70f2fd140f332e0`
