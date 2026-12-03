# EG-W3 8-serve-ordered-replay

- SHA: `82fdbf97e2e60fbd552c79c9c7383cb860e6286b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py ordered_replay --evidence /tmp/eg-multi-serve-replay.UpeqIA/verus-landed` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area ordered_replay --lake /tmp/eg-multi-serve-replay.UpeqIA/lake-axioms` (.): exit 0
- Verus verified 6 functions with zero errors, including the two production decisions and all three named harness laws.
- The three Verus mutants each failed with one expected postcondition diagnostic.
- The Lean links rejected three contract mutations covering skipped coordinates, substituted row counts, and publication before inventory exhaustion.
- `'RTDB.Link.ordered_replay.link_classify_replay_block' depends on axioms: [propext, Classical.choice, Quot.sound]`
- `'RTDB.Link.ordered_replay.link_replay_complete' does not depend on any axioms`
- The Lake wrapper captured the axiom output while forwarding Lake's exit status. Both proof tools used the machine-wide build semaphore.
- This receipt covers the ordered-replay decisions and their links. The Multi runtime cutover gate remains open.

Result: PASS
