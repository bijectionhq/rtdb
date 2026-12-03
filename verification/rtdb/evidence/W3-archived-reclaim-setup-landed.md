# W3 archived-reclaim-setup-landed

- SHA: `cdbfe4130cffacb93b1e308edcaf7e3846a6cf0d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 69.4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-repair-cli.RLm0mjuc/check_runner.py verification/run.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B verification/run.py --check-case-list` (.): exit 0

Result: PASS

The existing repair qualification still selects the same archived source, pinned Lake and Lean executables, module list and replay mode.
The focused check used a controlled capture and checked the build invocation without acquiring a second build slot.
The registry still includes all retained historical cases.
