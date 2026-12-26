import RTDB.Link.Generated
import RTDB.Trust.ListenerWait

namespace RTDB.Link.listener_wait

open RTDB.Trust.ListenerWait

def arrivalOf : Admission → Arrival
  | .serve => .Serve
  | .refuse => .Refuse
  | .close => .Close

theorem link_arrival (serving refusing places : Nat) :
    arrival serving refusing places = arrivalOf (byOccupancy serving refusing places) := by
  unfold arrival byOccupancy
  repeat' first | rfl | split | omega

theorem link_permit_arrival (places service refusal : Nat) :
    permit_arrival places service refusal = arrivalOf (byAvailability places service refusal) := by
  unfold permit_arrival byAvailability
  repeat' first | rfl | split | omega

theorem saturating_permits_select_arrival (places service refusal : Nat) :
    arrival (places - service) (places - refusal) places = permit_arrival places service refusal := by
  rw [link_arrival, link_permit_arrival, permit_projection]

#print axioms link_arrival
#print axioms link_permit_arrival
#print axioms saturating_permits_select_arrival

theorem link_same_protocol_spec (left right : List UInt8) :
    same_protocol_spec left right ↔ sameProtocol left right := by
  simp [same_protocol_spec, sameProtocol]

theorem link_permits_alpn_spec (allowed : List (List UInt8)) (negotiated : Option (List UInt8)) :
    permits_alpn_spec allowed negotiated ↔ protocolAccepted allowed negotiated := by
  cases negotiated <;> simp [permits_alpn_spec, protocolAccepted, List.length_eq_zero_iff] <;> rfl

theorem disjoint_listeners (left right : List (List UInt8)) (negotiated : Option (List UInt8))
    (first : left ≠ []) (second : right ≠ [])
    (separate : ∀ a ∈ left, ∀ b ∈ right, ¬ same_protocol_spec a b) :
    ¬ (permits_alpn_spec left negotiated ∧ permits_alpn_spec right negotiated) := by
  simp only [link_same_protocol_spec] at separate
  simp only [link_permits_alpn_spec]
  exact disjoint_protocols left right negotiated first second separate

#print axioms link_same_protocol_spec
#print axioms link_permits_alpn_spec
#print axioms disjoint_listeners

theorem link_waits_since (prior : Option Nat) (pending : Bool) (now : Nat) :
    waits_since prior pending now = since prior pending now := by
  cases prior <;> cases pending <;> simp [waits_since, since]

theorem link_late (prior : Option Nat) (now limit : Nat) :
    late prior now limit ↔ expired prior now limit := by
  cases prior <;> simp [late, expired] <;> omega

theorem pending_retries (start now limit : Nat) (ticks : List Nat) :
    late (ticks.foldl (fun prior tick => waits_since prior true tick) (some start)) now limit ↔
      start + limit ≤ now := by
  simp only [link_late, link_waits_since]
  exact retries_keep_deadline start now limit ticks

theorem progress_clears_the_timer (prior : Option Nat) (now next limit : Nat) :
    ¬ late (waits_since prior false now) now limit ∧
      (late (waits_since (waits_since prior false now) true next) next limit ↔ limit = 0) := by
  simp only [link_late, link_waits_since]
  exact progress_resets prior now next limit

#print axioms link_waits_since
#print axioms link_late
#print axioms pending_retries
#print axioms progress_clears_the_timer

end RTDB.Link.listener_wait
