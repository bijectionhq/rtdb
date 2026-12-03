# W0 W10-kafka-ack-publication-fences

- SHA: `560f05c5098383a78b8589ae5de4933cff063bdf`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 24.5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.Deployment` (.): exit 0

Result: PASS

The preceding build completed 110 jobs.
Both gate SHAs have build-input SHA-256 `dd3fc881d9d9324311a870f017db0e55b66b3539ebc82568c65a45a71ad46bd0`.
To reproduce it from the SHA above, follow `RTDB` imports from `RTDB.System` and `RTDB.System.Default.Deployment` to collect 109 proof sources.
Include `verification/rtdb/{lakefile.lean,lake-manifest.json,lean-toolchain,tools.env}`, sort the repository-relative paths, and hash one `<path> <git blob SHA>\n` line per path.
Use `git rev-parse <SHA>:<path>` for each Git blob SHA and `-` for the absent manifest.
The local ref `kernel/r-w10-ack-publication-checked-20261203` also preserves the build SHA across rebases.
The two changed Reclaim sources sit outside the proof closure.
The updated audit ran after its `dfc1a8e9cb` change, checked both Reclaim sources with the source fences and audited 10,774 built RTDB declarations.
The gate also sees the local Lake cache and preceding untracked evidence.
