# W9 minimality-and-park-guides

- SHA: `41498edca9b446927cf6bc7504204b2a233bb167`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path; import subprocess; controls = Path("verification/rtdb/RTDB/Core/Temporal/Controls.lean").read_text(); receipt = Path("verification/rtdb/evidence/W4-temporal-minimality-audit.md").read_text(); assert "theorem publishing_a_transfer_exposes_both_writes" in controls and "theorem visible_half_transfer_breaks_balance" in controls; assert "Worktree changes: none" in receipt and "Result: PASS" in receipt; agent = Path("rust/crates/multi/src/agent.rs").read_text(); planner = Path("rust/crates/multi/src/agent/owed.rs").read_text(); sink = Path("rust/crates/db/src/multi/obligation_sink.rs").read_text(); assert "self.arm_owed(inc, &self.pool, &parked.obligations" in agent and "ObligationReason::ErasureDeadline => OwedReason::ErasureDeadline" in planner; assert "sink.arm(self.options.database, &obligations).await" in sink and "rtdb_obligation_arm_failed" in sink; uses = subprocess.check_output(["git", "grep", "-n", "-F", "with_obligation_sink(", "HEAD", "--", "rust/crates"], text=True).splitlines(); assert len(uses) == 1 and "pub fn with_obligation_sink(" in uses[0], uses; print("Checked the audited temporal witnesses, durable park obligations and optional commit-time sink source")'` (.): exit 0

Result: PASS
