# W0 W10-default-foundations-rebase

- SHA: `8bf3948bce045692f4dc41be0f91ed4062faa24b`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 95.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Controls` (.): exit 0

Result: PASS

This audit checked 6,136 RTDB declarations.
The worktree changes were untracked Lake build outputs and an empty dependency manifest.
The rebase added only erasure modules outside the two built targets' imports and evidence.
The 42-job build at `249490c571` therefore covers the same Lean inputs.

The other built sources, Lake configuration and toolchain are from upstream `56658a83a7`.
The seven changed Lean inputs have these Git blob IDs in both the build and audit checkouts.

- `verification/rtdb/RTDB/System.lean` `eae3753e060eaccc5c6bed2297bf27fafe83243f`
- `verification/rtdb/RTDB/System/Assumptions/Erasure.lean` `5797cf057beef86d1d3b5ce832446bd4346ba97e`
- `verification/rtdb/RTDB/System/Controls.lean` `36c8f0d1f3f3d74b167f9dc73f35d558aa0c17d6`
- `verification/rtdb/RTDB/System/Default.lean` `4fadaea168374f69849a2e2717253fe17e407728`
- `verification/rtdb/RTDB/System/Default/Deployment.lean` `5977b1af5f52196808972df6fc2f920d0f429a55`
- `verification/rtdb/RTDB/System/Default/History.lean` `fe83a5ec4083212b602cc6178da12cadf88c8170`
- `verification/rtdb/RTDB/System/Default/Port.lean` `0da746682d208d219aee0d8a8ee6da9e0759e6cf`
