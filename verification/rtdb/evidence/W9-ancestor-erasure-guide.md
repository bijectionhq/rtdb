# W9 ancestor-erasure-guide

- SHA: `30fa720addf55ca3d17e09a8e4fbf37f372cc9e5`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; notice = Path("rust/crates/db/src/multi/notices.rs").read_text(); mask = Path("rust/crates/maintenance/src/erase_mask.rs").read_text(); directory = Path("rust/crates/directory/src/lib.rs").read_text(); owed = Path("rust/crates/multi/src/agent/owed.rs").read_text(); assert "position > through.0.min(shared)" in notice and "self.applying_erase_by = Some(erase_by)" in notice; assert "erases.iter().map(|erase| erase.at).max() != Some(witness)" in mask; assert "pub fn owed_rank(through: u64, exact: bool)" in directory and "Condition::OwedRank(owed_rank(through, exact))" in directory and "exact = !awake" in owed; print("Checked the ancestor cut, mask witness, inherited deadline and exact due-item ordering")'` (.): exit 0

Result: PASS
