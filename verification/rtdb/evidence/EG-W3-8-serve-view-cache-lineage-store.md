# EG-W3 8-serve-view-cache-lineage-store

- SHA: `5f025a3373f46be31dd1ad4a26806f0dd6023755`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 65.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py view-cache` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/eg-multi-serve-replay.UpeqIA/view-cache-lineage-store-controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0

Result: PASS

## Checked behavior

The structural check follows the founder resolved by domain open into the resident unit store, the buffer pool built from that store, and the pool installed in Node serving.
The three controls substituted a different founder, built the resident pool from the domain store, and supplied a domain-wide pool to Node serving.
Each control was rejected at its named boundary.
This receipt verifies the source shell. The native serving and cross-family runtime cases remain unverified.
