/- The order verdict for one authenticated, non-coalesced keyed firing prefix. -/
namespace RTDB.Trust.WakeupFiring

abbrev Event := Nat × Nat

inductive Source where
  | allowed (event : Event)
  | revoked (event : Event)
  | unverified (event : Event)
  deriving DecidableEq, Repr

inductive Firing where
  | apply
  | retireAndReevaluate (events : List Event)
  | unavailable
  deriving DecidableEq, Repr

def evaluate : List Source → Option (List Event)
  | [] => some []
  | .allowed _ :: rest => evaluate rest
  | .revoked event :: rest => (evaluate rest).map (fun events => event :: events)
  | .unverified _ :: _ => none

def decide (sources : List Source) : Firing :=
  match sources with
  | [] => .unavailable
  | _ :: _ =>
    match evaluate sources with
    | none => .unavailable
    | some [] => .apply
    | some (event :: rest) => .retireAndReevaluate (event :: rest)

def Source.event : Source → Event
  | .allowed event | .revoked event | .unverified event => event

def remaining (sources : List Source) (retired : List Event) : List Source :=
  sources.filter (fun source => !retired.contains source.event)

theorem allowed_sources_cannot_hide_a_later_decision (events : List Event) (rest : List Source) :
    evaluate (events.map Source.allowed ++ rest) = evaluate rest := by
  induction events with
  | nil => rfl
  | cons event events ih => simp [evaluate, ih]

theorem revoked_source_blocks_the_entire_arm (event : Event) (rest : List Source) :
    decide (.revoked event :: rest) ≠ .apply := by
  cases h : evaluate rest <;> simp [decide, evaluate, h]

theorem mixed_firing_retires_only_the_revoked_sources :
    decide [.allowed (1, 0), .revoked (1, 1), .allowed (1, 2), .revoked (2, 0)] =
      .retireAndReevaluate [(1, 1), (2, 0)] := by decide

theorem an_unverified_source_withholds_even_a_preceding_retirement :
    decide [.revoked (1, 0), .unverified (1, 1)] = .unavailable := by decide

theorem reevaluation_over_the_remaining_sources_can_order :
    decide (remaining [.allowed (1, 0), .revoked (1, 1), .allowed (2, 0)] [(1, 1)]) = .apply := by decide

theorem an_empty_prefix_cannot_order :
    decide [] = .unavailable := by decide

end RTDB.Trust.WakeupFiring

#print axioms RTDB.Trust.WakeupFiring.allowed_sources_cannot_hide_a_later_decision
#print axioms RTDB.Trust.WakeupFiring.revoked_source_blocks_the_entire_arm
#print axioms RTDB.Trust.WakeupFiring.mixed_firing_retires_only_the_revoked_sources
#print axioms RTDB.Trust.WakeupFiring.an_unverified_source_withholds_even_a_preceding_retirement
#print axioms RTDB.Trust.WakeupFiring.reevaluation_over_the_remaining_sources_can_order
#print axioms RTDB.Trust.WakeupFiring.an_empty_prefix_cannot_order
