# W3 first-activation-audit

- SHA: `fc19caeca3361a0b40eb3fecde5c79988d96e07e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 34.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w3-first-activation-audit.py fc19caeca3` (.): exit 0

Result: PASS

The call-site scan at `fc19caeca3` found 13 authenticated-ledger constructors, four file-service opens and two file-service directory creations under test-module guards.
`KeyService` references were confined to its defining and file-provider crates.
Production Node and Server callers opened the existing `FileKms` format.
No local release tag contained either additive constructor.
The reviewed first production activation uses a fresh authenticated v2 ledger and a separately commissioned service vault.
