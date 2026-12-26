import RTDB.Link.Generated
import RTDB.Read.Changes

namespace RTDB.Link.answer_egress

open RTDB.Read.Changes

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
  cases closed <;> simp [admits_cutoff_spec, egressAllowed, List.forall_mem_cons, earlier]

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
