import RTDB.Link.Generated
import RTDB.System.Compose.TrimRelease

/-! The trim basis lets a record go only up to `TrimCut::limit` (`rust/crates/log/src/release_evidence/trim_cut.rs`, spec `trim_limit`),
which is `RTDB.System.Compose.TrimRelease.limit`: the floor it releases is covered by the checkpoint it names
(`TrimRelease.released_covered`).
The six postconditions in `database_scope/retirement_step.rs` connect the public head, segment selection, disposal and
the attested key lease to the same model. -/

namespace RTDB.Link.trim_release

open RTDB.System.Compose

theorem link_head_is_public (restoring : Bool) :
    head_is_public restoring ↔ TrimRelease.publicHead restoring := by
  cases restoring <;> simp [head_is_public, TrimRelease.publicHead]

theorem link_may_trim (covered accounted : Bool) :
    may_trim covered accounted ↔ TrimRelease.mayTrim covered accounted := by
  rfl

theorem link_stands_here (owns ended : Bool) :
    stands_here owns ended ↔ TrimRelease.holdsHead owns ended := by
  cases ended <;> simp [stands_here, TrimRelease.holdsHead]

def endingOf : TrimRelease.Disposal → Ending
  | .same => .Same
  | .pending => .NotYet
  | .invalid => .Other

theorem link_ended_as (observed : Option Nat) (recorded : Nat) (settled : Bool) :
    ended_as observed recorded settled = endingOf (TrimRelease.disposal observed recorded settled) := by
  cases observed with
  | none => rfl
  | some last =>
    by_cases h : last = recorded <;> cases settled <;> simp [ended_as, endingOf, TrimRelease.disposal, h]

theorem link_in_cut (last above through : Nat) :
    in_cut last above through ↔ TrimRelease.inCut last above through := by
  rfl

theorem link_lease_end (atMs leaseUs : Nat) :
    lease_end atMs leaseUs = TrimRelease.attestedDeadline atMs leaseUs := by
  rfl

theorem link_trim_limit (asked held : Nat) :
    trim_limit asked held = RTDB.System.Compose.TrimRelease.limit held asked := by
  unfold trim_limit RTDB.System.Compose.TrimRelease.limit
  rfl

theorem link_of_spec (consistent same : Bool) (position held : Nat) :
    of_spec consistent same position held ↔ RTDB.System.Compose.TrimRelease.permits consistent same position held := by
  cases consistent <;> cases same <;> simp [of_spec, RTDB.System.Compose.TrimRelease.permits]

#print axioms link_head_is_public
#print axioms link_may_trim
#print axioms link_stands_here
#print axioms link_ended_as
#print axioms link_in_cut
#print axioms link_lease_end
#print axioms link_of_spec
#print axioms link_trim_limit

end RTDB.Link.trim_release
