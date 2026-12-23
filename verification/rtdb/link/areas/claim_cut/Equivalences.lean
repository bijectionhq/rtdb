import RTDB.Link.Generated
import RTDB.Multi.ClaimCut

/-! `tx/src/transact/cut_step.rs` `source` and `recorded`, the contracts of `cut_source` and `recorded_time` in Verus area
`claim_cut`, are Lean `RTDB.Multi.ClaimCut.source` and `recordedTime`. -/

namespace RTDB.Link.claim_cut

open RTDB.Multi

def sourceOf : ClaimCut.Source → CutSource
  | .unknown => .Unknown
  | .head => .Head
  | .trailing => .Trailing
  | .recorded => .Recorded

theorem link_source (same : Bool) (version head applied : Nat) (belowRoot : Bool) :
    source same version head applied belowRoot =
      sourceOf (ClaimCut.source same version head applied belowRoot) := by
  by_cases own : version = head
  · subst own
    by_cases beyond : applied < version <;> cases same <;> cases belowRoot <;>
      simp [source, ClaimCut.source, sourceOf, beyond]
  · by_cases beyond : applied < version <;> by_cases past : head ≤ version <;>
      cases same <;> cases belowRoot <;>
      simp [source, ClaimCut.source, sourceOf, beyond, own, past]

theorem link_recorded (found : Option Int) (position : Nat) :
    recorded found position = ClaimCut.recordedTime found position := by
  cases found <;> simp [recorded, ClaimCut.recordedTime, ClaimCut.timeMin]

#print axioms link_source
#print axioms link_recorded

end RTDB.Link.claim_cut
