# W0 W10-foundations-rebase

- SHA: `7f99c13e373ae76eafc346d72434b526daaee9dd`
- Host: `sachas-mini.home`
- Range: `HEAD~2..HEAD`
- Worktree changes: present
- free_disk_gib: 48.1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Controls` (.): exit 0

## Lake build inputs

The Git blob IDs from the original build match the audited commit.
The audit ran with the generated `.lake` directory and the empty `lake-manifest.json` in the working tree.

| Path in `verification/rtdb` | Git blob |
| --- | --- |
| `lakefile.lean` | `ae2431d3d1785ecfc54d552e9fb12d75b5567449` |
| `lean-toolchain` | `a6aff065db2882c535684f8c5bcd4f16e9a23915` |
| `RTDB/Serve/Lease.lean` | `75bfbf069633c92fac46765758cda41d5e89df5e` |
| `RTDB/Erase/Timed.lean` | `d27fc91218d3f71e9fc87aea88145d60189ad111` |
| `RTDB/System.lean` | `09193a139542a2ecc06288069ff53faa4ba5363c` |
| `RTDB/System/Scope.lean` | `242daa01e59f0b62126277073e5230747cb16972` |
| `RTDB/System/Units.lean` | `54487779cde73c8f65adff2f96268920b729d0c7` |
| `RTDB/System/Params.lean` | `6ec1b44fb8d52c16d84c9a00ec32598ad28c8a74` |
| `RTDB/System/Assumptions.lean` | `0d5afbd4082ebf4f53824248f9a219dbe3c896ac` |
| `RTDB/System/Controls.lean` | `806c8343c511b7abb106756f5a21c9ecddfad5b6` |

Result: PASS
