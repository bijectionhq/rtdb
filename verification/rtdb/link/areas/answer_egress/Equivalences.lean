import RTDB.Link.Generated
import RTDB.Read.Changes

namespace RTDB.Link.answer_egress

open RTDB.Read.Changes

theorem link_combined {G : Type} [Nonempty G] (first second : List G) :
    combined first second = joinedGrants first second := by
  rfl

theorem link_carried {T G : Type} [Nonempty T] [Nonempty G] (value : T) (grants : List G) :
    carried value grants = carry value grants := by
  rfl

#print axioms link_carried

theorem link_cleared_result_spec {T E G : Type} [Nonempty T] [Nonempty E] [Nonempty G]
    (answer : Except E T) (grants : List G) :
    cleared_result_spec answer grants = clearedResult answer grants := by
  cases answer <;> rfl

theorem a_combined_reply_keeps_every_grant {T E G : Type} [Nonempty T] [Nonempty E] [Nonempty G]
    (value : T) (first second : List G) :
    cleared_result_spec (Except.ok value : Except E T) (combined first second) =
      .ok (value, first ++ second) := by
  simp [link_cleared_result_spec, link_combined, clearedResult, carry, joinedGrants]

#print axioms link_combined
#print axioms link_cleared_result_spec
#print axioms a_combined_reply_keeps_every_grant
#print axioms RTDB.Read.Changes.a_combined_answer_needs_both_grant_sets

theorem link_closed_after_lock_spec (closed poisoned : Bool) (cutoffs : List Nat)
    (grantsLive : Bool) (now : Nat) :
    (¬ closed_after_lock_spec closed poisoned ∧ heldAdmits false (heldCutoff cutoffs) grantsLive now) ↔
      poisoned = false ∧ egressAllowed closed cutoffs grantsLive now := by
  rw [held_cutoff_exact]
  cases closed <;> cases poisoned <;> simp [closed_after_lock_spec, egressAllowed]

theorem link_installed_cutoff_spec (prior : Option Nat) (incoming : Nat) :
    some (installed_cutoff_spec incoming (prior.map (fun bound => min bound incoming))) =
      heldCutoff (prior.toList ++ [incoming]) := by
  cases prior <;> rfl

#print axioms link_closed_after_lock_spec
#print axioms link_installed_cutoff_spec

theorem link_admits_egress_spec (closed : Bool) (held : Option Nat) (grantsLive : Bool) (now : Nat) :
    admits_egress_spec closed (held.all (fun cutoff => decide (now < cutoff))) grantsLive ↔
      heldAdmits closed held grantsLive now := by
  cases closed <;> simp [admits_egress_spec, heldAdmits]

theorem link_admits_cutoff_spec (closed : Bool) (prior : List Nat) (incoming now : Nat) :
    admits_cutoff_spec closed (decide (now < incoming))
      ((heldCutoff prior).all (fun cutoff => decide (now < cutoff))) ↔
      egressAllowed closed (incoming :: prior) true now := by
  have earlier : (heldCutoff prior).all (fun cutoff => decide (now < cutoff)) = true ↔
      ∀ cutoff ∈ prior, now < cutoff := by
    simpa [heldAdmits, egressAllowed] using held_cutoff_exact false prior true now
  cases closed <;> simp [admits_cutoff_spec, egressAllowed, earlier]

theorem link_relay_allowed (windows : List Nat) (limited : Bool) :
    relay_allowed windows.length limited ↔ boundedRelay windows limited := by
  cases windows <;> simp [relay_allowed, boundedRelay]

theorem link_frame_allowed (window : Nat) (bounds : List Nat) (grantsLive : Bool) (now : Nat) :
    frame_allowed (if now < bounds.foldl min window then some grantsLive else none) ↔
      egressAllowed false (window :: bounds) grantsLive now := by
  rw [← held_cutoff_exact]
  by_cases live : now < bounds.foldl min window <;>
    simp [frame_allowed, heldAdmits, heldCutoff, live]

#print axioms link_admits_egress_spec
#print axioms link_admits_cutoff_spec
#print axioms link_relay_allowed
#print axioms link_frame_allowed

end RTDB.Link.answer_egress
