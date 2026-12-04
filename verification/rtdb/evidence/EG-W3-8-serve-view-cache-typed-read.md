# EG-W3 8-serve-view-cache-typed-read

- SHA: `5f2bcddc42836f07398676da89e3655c2956ed14`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B verification/rtdb/shell_gate.py view-cache` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /var/folders/87/d8zqgzkn5z33s3s68cnw59zh0000gn/T//eg-multi-serve-typed-view.iZIr1uXZ/view-cache-controls.py .` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check 'HEAD^' HEAD` (.): exit 0
- Controls rejected substituting the current head for the captured cut, imposing the current head's time cap, and discarding the typed read before the statement hands it to Query.
- Axioms: none.

Result: PASS
