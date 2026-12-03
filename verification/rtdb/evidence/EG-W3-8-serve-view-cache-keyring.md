# EG-W3 8-serve-view-cache-keyring

- SHA: `87a8cee1bbb6c6833b54d7abb662c10deaa82757`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 56.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py view-cache` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/eg-multi-serve-replay.UpeqIA/view-cache-keyring-controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0

Result: PASS

## Checked behavior

The check follows the holder's single settled and confirmed head through Node admission, the exact mirror, the captured query head and table residency.
The Flight opener retries only before the first batch and hands each data batch off with the opened cursor's grant.
The individual controls removed the holder confirmation, bypassed the mirror comparison, substituted the captured head, substituted the active snapshot, changed the erasure head, bypassed first-batch opening, used another first-batch view, removed the retry bound, retried an arbitrary error, reopened after output, and substituted the handoff grant.
All eleven controls were rejected.
This receipt verifies the source shell. The native Node and Flight checks and the end-to-end NC40 trace remain open.
