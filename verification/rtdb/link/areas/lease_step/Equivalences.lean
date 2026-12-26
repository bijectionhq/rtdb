import RTDB.Link.Generated
import RTDB.Erase.KeyringLease
import RTDB.Erase.SegmentKeyCopies

/-! `keys/src/keyrings/lease_step.rs` `running`, the contract of `is_running` in Verus area `lease_step`, is Lean
`RTDB.Erase.KeyringLease.Lease.holds`. A lease that runs is a copy that `RTDB.Erase.SegmentKeyCopies` counts as usable, so its
bound on every use holds for the lease cache of `rtdb_keys`. Lean also counts the instant at which the lease ends. -/

namespace RTDB.Link.lease_step

open RTDB.Erase

theorem link_covers_arrival (asked finished : Nat) :
    covers_arrival asked finished ↔ KeyringLease.coversArrival asked finished := by
  unfold covers_arrival KeyringLease.coversArrival
  omega

theorem link_has_margin (now until half : Nat) :
    has_margin now until half ↔ KeyringLease.hasMargin now until half := by
  unfold has_margin KeyringLease.hasMargin
  omega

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

open scoped Classical in
theorem link_parent_revocation_bound (own term revoked started observed now : Nat)
    (lease : KeyringLease.Lease)
    (opened : KeyringLease.readHome revoked started observed = some lease)
    (useNow : running now (if opener_limits own (lease.started + term) then lease.started + term else own)) :
    now < revoked + term := by
  have parent := ((link_joint_use own (lease.started + term) now).mp useNow).2
  exact KeyringLease.read_before_revocation_bounds_each_chunk opened ((link_running lease term now).mp parent)

open scoped Classical in
/-- A joint lease leaves an opening margin exactly when both independent leases do. -/
theorem link_joint_margin (own opener now half : Nat) :
    has_margin now (if opener_limits own opener then opener else own) half ↔
      KeyringLease.hasMargin now own half ∧ KeyringLease.hasMargin now opener half := by
  unfold has_margin opener_limits KeyringLease.hasMargin
  split <;> omega

/-- Every checked chunk of a completed attempt is within its opener's revocation bound. -/
theorem link_complete_attempt_bound (term revoked started observed : Nat)
    (lease : KeyringLease.Lease) (times sealed : List Nat)
    (opened : KeyringLease.readHome revoked started observed = some lease)
    (accepted : KeyringLease.sealChunks term lease times = some sealed)
    (now : Nat) (member : now ∈ sealed) :
    running now (lease.started + term) ∧ now < revoked + term := by
  have live := (KeyringLease.complete_attempt_checks_every_chunk accepted).2 now member
  exact ⟨(link_running lease term now).mpr live,
    KeyringLease.read_before_revocation_bounds_each_chunk opened live⟩

#print axioms link_joint_margin
#print axioms link_complete_attempt_bound
#print axioms link_covers_arrival
#print axioms link_has_margin
#print axioms link_parent_revocation_bound
#print axioms link_running
#print axioms link_opener_limits
#print axioms link_joint_use
#print axioms link_running_copy

end RTDB.Link.lease_step
