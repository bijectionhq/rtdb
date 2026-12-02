# W0 W10-database-isolation-sources

- SHA: `56451d21869319541c47ae4fa5df1e64fd03f6fa`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 32.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Execution.Isolation` (.): exit 0

Result: PASS

The rebase changed the package root and moved three differential launchers out of the proof library.
The 85-module proof input and gate fingerprint remains `ac2d8621ef3ffa8d81d7150e7cfc137e2ebc7a8536a5b77a931e682157dbf923`, matching [the clean build](W0-W10-database-isolation.md).
The source fences checked the revised package and the scoped axiom audit checked 9,410 declarations.
