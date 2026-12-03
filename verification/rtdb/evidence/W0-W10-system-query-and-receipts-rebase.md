# W0 W10-system-query-and-receipts-rebase

- SHA: `67480336a602b3b3a1dff5076abd5ffbe76f3c9c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 63.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w10-query-admission-commit.AJJ3Z0/check-new-recovery.py` (.): exit 0

Result: PASS

The direct continuation rebuilt `RTDB.Recovery.Cover`, `RTDB.Recovery.Cursor` and their affected importers with warnings as errors.
It elaborated 44 modules in total and reused unchanged objects from the [119-job System build](W0-W10-system-query-and-receipts.md).
The source fences checked the RTDB tree, and the declaration audit checked 12,270 declarations.
Every tracked proof and gate input matched the reported SHA.
The worktree status recorded the untracked local Lake cache.
The three System roots named in that build have a 118-module import closure with fingerprint `2ad778de3cda899301048ad4ebaf4c340c153b3e0e0cfc68f5584a6ebfbd23b3`.
The [first-settlement evidence](W0-W10-first-key-settlement-direct.md) records the scratch library, audit and fingerprint procedures.
For this continuation, use the three System roots and the cache from `9ccf935f59`.
Traverse the roots’ RTDB imports in source order and compile dependencies before their importers.
Compile a module when its source differs from the cache baseline, an import was rebuilt, or the baseline object is absent.
Otherwise reuse its baseline `.olean` and companion objects in the scratch library.
