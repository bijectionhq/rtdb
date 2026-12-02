# W0 W10-default-replay-header-sources

- SHA: `7bf29588b612278bf3b56d438c10b995ffa95576`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 33.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.ReplayHeader` (.): exit 0

Result: PASS

The 104-module proof input and gate fingerprint remains `3e67f67db79572cfec5ea1f7ac10171378cce897dd82da52aa897adac938987c` after rebasing over `77532bc830`.
The rebase changed four representation sources outside that proof closure, and the source fence passed on all four.
The declaration audit again checked 10,500 RTDB declarations against the unchanged proof inputs.
The reported worktree changes are Lake artifacts and the generated manifest, which were excluded from the commit.
