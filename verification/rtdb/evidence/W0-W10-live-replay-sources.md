# W0 W10-live-replay-sources

- SHA: `c128a84afca1e6efce6493fcabb7f27d48e4d1cc`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 32.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.Deployment --module RTDB.System.Execution.FeedHolds` (.): exit 0

Result: PASS

The rebase incorporated the native W5 compaction and catalog files from `98f5e84b9f` and `6f9f058a29` outside the built W10 closure.
The 69-module proof input and gate fingerprint remains `00a7b91d30128be6ada32325ef1f77f4a29d8e1d18d3937fc65b49490cacf81e`, matching [the clean build](W0-W10-live-replay.md).
The source fences checked the new files and the scoped axiom audit checked 7,739 declarations.
