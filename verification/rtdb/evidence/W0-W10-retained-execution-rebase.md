# W0 W10-retained-execution-rebase

- SHA: `2a33b5bc434cf80619ea5782cf0432094ffc75d6`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 36.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.IntakeTrim --module RTDB.System.Assumptions.ErasureProgress --module RTDB.System.Execution --module RTDB.System.Execution.FeedHolds` (.): exit 0

Result: PASS
Compared proof inputs against build revision `75586b6d08db6fbe672270d8176d55a1ce965e3a` after rebasing onto `37cbfdd3d9a2624f491c89a696dde417c96da8d3`.
All 53 Lean sources imported by the scoped build and the gate inputs match the recorded build.
Both trees have proof-input SHA-256 `afcbaae0d6d37a58b7dff1a152acb4e788c49ccf9e7c5efdf352fcbfcb50895e`.
This hashes one line per repository-relative path, sorted by path, in the form `path git-blob-id` followed by a newline.
Use the 53-module RTDB import closure rooted at `RTDB.System` plus `audit_axioms.py`, `gate.py`, `lakefile.lean`, `lake-manifest.json`, `lean-toolchain` and `tools.env` under `verification/rtdb`.
For an absent path, use `-` as its blob ID.
The two changed Lean sources lie outside that import closure.

- `RTDB/Reclaim/Native.lean` at blob `833ee98549ab18ae20a8cea85b93fc99f8a17ac9`.
- `RTDB/Reclaim/NativeControls.lean` at blob `72d2de169cab0d7fdaad9f07ea08447ab0453caa`.

The source fence passed on the rebased tree, including the two changed Reclaim sources.
The axiom audit checked 7,028 declarations from the scoped build.
The worktree status includes the local Lake build cache and generated empty manifest.
