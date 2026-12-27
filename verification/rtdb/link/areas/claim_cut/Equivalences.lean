import RTDB.Link.Generated
import RTDB.Writer.ClaimCut

/-! `tx/src/transact/cut_step.rs` `source`, `claimed` and `recorded`, the contracts of `cut_source`, `claim_source` and
`recorded_time` in Verus area `claim_cut`, are Lean `RTDB.Multi.ClaimCut.source`, `claim` and `recordedTime`. -/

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

def claimOf : ClaimCut.Claim → Claim
  | .undone => .Undone
  | .stands given => .At (sourceOf given)

theorem link_claimed (same undone : Bool) (version head applied : Nat) (belowRoot : Bool) :
    claimed same undone version head applied belowRoot =
      claimOf (ClaimCut.claim same undone version head applied belowRoot) := by
  cases same <;> cases undone <;> simp [claimed, ClaimCut.claim, claimOf, link_source]

theorem link_recorded (found : Option Int) (position : Nat) :
    recorded found position = ClaimCut.recordedTime found position := by
  cases found <;> simp [recorded, ClaimCut.recordedTime, ClaimCut.timeMin]

#print axioms link_source
#print axioms link_claimed
#print axioms link_recorded

end RTDB.Link.claim_cut
