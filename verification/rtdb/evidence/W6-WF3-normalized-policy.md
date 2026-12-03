# W6 WF3-normalized-policy

- SHA: `6a336cbb5ddba409c95e00f3309072b170566142`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: none
- free_disk_gib: 79.2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized bash /tmp/rtdb-w6-lean.RtoJsO/check-released-policy-link` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w6-normalized-policy.NMeB3U/verification/rtdb/run_area.py takeover_policy` (.): exit 0

- Verus checked the production classifier and all four mutation controls. The Lean equivalence passed its axiom audit and rejected both link controls.
- The Lean relation uses the premise that a released view cannot be own. Adapter commit `c0ba5154bf` supplies it through `HeadLin::holds` and `HeadLin::view`.

Result: PASS
