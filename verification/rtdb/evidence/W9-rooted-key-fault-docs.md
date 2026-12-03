# W9 rooted-key-fault-docs

- SHA: `688b7f0422962a0cf004a668f4a8b3fbd6a3bf87`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 29.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized rg -n '^theorem key_failure_classified' verification/rtdb/RTDB/Erase/Views.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized rg -n '^theorem key_failure_below_clip' verification/rtdb/RTDB/Erase/Views.lean` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized rg -n '^theorem erased_single_origin' verification/rtdb/RTDB/Erase/Views.lean` (.): exit 0

Result: PASS
