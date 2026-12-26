import RTDB.Link.Generated
import RTDB.Erase.KeyringLease
import RTDB.Erase.SegmentKeyCopies

/-! `keys/src/keyrings/lease_step.rs` `running`, the contract of `is_running` in Verus area `lease_step`, is Lean
`RTDB.Erase.KeyringLease.Lease.holds`. A lease that runs is a copy that `RTDB.Erase.SegmentKeyCopies` counts as usable, so its
bound on every use holds for the lease cache of `rtdb_keys`. Lean also counts the instant at which the lease ends. -/

namespace RTDB.Link.lease_step

open RTDB.Erase

theorem link_opener_limits (own opener : Nat) :
    opener_limits own opener ↔ KeyringLease.openerLimits own opener := by
  simp only [opener_limits, KeyringLease.openerLimits]

open scoped Classical in
theorem link_joint_use (own opener now : Nat) :
    running now (if opener_limits own opener then opener else own) ↔
      running now own ∧ running now opener := by
  unfold running opener_limits
  split <;> omega

theorem link_running (lease : KeyringLease.Lease) (term now : Nat) :
    running now (lease.started + term) ↔ lease.holds term now := by
  simp only [running, KeyringLease.Lease.holds]

theorem link_running_copy (now limit : Nat) (kind : SegmentKeyCopies.Kind) (runs : running now limit) :
    (⟨kind, (limit : Int)⟩ : SegmentKeyCopies.Copy).Usable (now : Int) := by
  simp only [running] at runs
  simp only [SegmentKeyCopies.Copy.Usable]
  omega

#print axioms link_running
#print axioms link_opener_limits
#print axioms link_joint_use
#print axioms link_running_copy

end RTDB.Link.lease_step
