# W2 allium-current-switches

- SHA: `72e2d93bd11f91c9e56bd5433664df84cb7fe291`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-allium-compare.py /tmp/r-w2-allium-skills.KwYDwn/allium b0b7dc932a` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --check b0b7dc932a HEAD -- dev/doc/db.allium` (.): exit 0

- Applied the [Allium weed skill](https://github.com/juxt/allium/blob/7f615cef94a189bc4153b3f510517a71220d5fe2/skills/weed/SKILL.md) to the landed W2 clauses for frame durability, startup claim, inherited checkpoint readiness, external resume and fork bootstrap.
- [Allium CLI v3.7.2](https://github.com/juxt/allium-tools/releases/tag/v3.7.2) reported the same 37 existing diagnostics as the `b0b7dc932a` baseline, including the imports in both runs. The raw `check` status was 1 on each revision. The comparison added no diagnostics, and `analyse` reported no process findings for `dev/doc/db.allium`.
- The current `Attach` and `Detach` rules describe Classic replay. The incarnation catalog, certified Kafka recovery and sharing-fork activation remain additive until their live dispatch switches land.

Result: PASS
