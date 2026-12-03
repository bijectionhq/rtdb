# W3 native-repair-cli-landed

- SHA: `c67ac5e156a2718aacde1ea2880f95b582970bc2`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B rust/crates/reclaim/qualification/repair_cli_controls.py /Users/sachaichbiah/.elan/bin/lean +leanprover/lean4:v4.35.0` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-repair-cli.RLm0mjuc/check_cli.py` (.): exit 0

Result: PASS

The tracked launcher controls checked separate captures, refusal when an exact witness occurs later in the same capture, refusal without a verified or replayed effect, and usage without an input path.
The broader replay exercised both repair modes, missing enrollment and verification, the existing worker capture, and the normalized ledger command.
The launcher loaded implementation modules from the package build at `099c9427a3`, recorded in `W3-native-repair-join-landed.md`.
The only RTDB Lean source changes since that build are elsewhere in the Erase package.
