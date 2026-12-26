import RTDB.Link.Generated
import RTDB.Writer.EraseAdmission

namespace RTDB.Link.erase_admission

open RTDB.Writer

theorem link_is_leg_live_spec (expiry grant : Option Int) :
    is_leg_live_spec expiry grant ↔ EraseAdmission.legLive expiry grant := by
  cases expiry <;> cases grant <;> simp [is_leg_live_spec, EraseAdmission.legLive]

theorem link_runs_from_spec (request : Option Int) (commit : Int) :
    runs_from_spec request commit = EraseAdmission.origin request commit := by
  cases request with
  | none => simp [runs_from_spec, EraseAdmission.origin]
  | some start =>
    simp only [runs_from_spec, EraseAdmission.origin, Option.getD]
    split <;> omega

theorem link_agrees_spec (decision ceiling assigned witness : Int) :
    agrees_spec decision ceiling assigned witness ↔ EraseAdmission.witnessed decision ceiling assigned witness := by
  unfold agrees_spec EraseAdmission.witnessed
  omega

theorem link_resolution_deadline_spec (commit legal : Int) (family first : Option Int) :
    resolution_deadline_spec commit legal family first = EraseAdmission.resolutionDeadline commit legal family first := by
  cases family <;> cases first <;>
    simp [resolution_deadline_spec, EraseAdmission.resolutionDeadline, Int.min_def, Int.max_def] <;> grind

theorem link_keep_copy_spec {E : Type} [Nonempty E] (answer : Except E Bool) :
    keep_copy_spec answer = EraseAdmission.retainCopy answer := by
  cases answer with
  | error => rfl
  | ok erased => cases erased <;> simp [keep_copy_spec, EraseAdmission.retainCopy]

theorem link_single_step {T : Type} [Nonempty T] (first : Option T) (another : Bool) :
    single_step first another = EraseAdmission.uniqueStep first another := by
  cases another <;> simp [single_step, EraseAdmission.uniqueStep]

theorem link_copies_match_spec (puts copies : Nat) :
    copies_match_spec puts copies ↔ EraseAdmission.counted puts copies := by
  simp [copies_match_spec, EraseAdmission.counted]

theorem link_same_order (canonical slot fingerprint : Bool) :
    same_order canonical slot fingerprint ↔ EraseAdmission.sameOrder canonical slot fingerprint := by
  cases canonical <;> cases slot <;> cases fingerprint <;> simp [same_order, EraseAdmission.sameOrder]

#print axioms link_keep_copy_spec
#print axioms link_single_step
#print axioms link_copies_match_spec
#print axioms link_same_order
#print axioms EraseAdmission.a_kept_copy_has_all_its_answers
#print axioms EraseAdmission.one_preparation_for_the_order
#print axioms link_resolution_deadline_spec
#print axioms link_agrees_spec
#print axioms link_is_leg_live_spec
#print axioms link_runs_from_spec

end RTDB.Link.erase_admission
