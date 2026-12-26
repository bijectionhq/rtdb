import RTDB.Link.Generated
import RTDB.Reclaim.LateWrites

namespace RTDB.Link.late_writes

open RTDB.Reclaim

def ownerOf : By → LateWrites.Owner
  | .Writer => .writer
  | .EraseJob => .erase
  | .LogTail => .tail

def actionOf {R : Type} : Step R → LateWrites.Action R
  | .Keep ring => .hold ring
  | .Destroy id => .destroy id
  | .Release => .release

theorem link_step_spec {R : Type} [Nonempty R] (owner : By) (ring : Option R) (closed : Bool) :
    actionOf (step_spec owner ring closed) = LateWrites.claim (ownerOf owner) ring closed := by
  cases owner <;> cases ring <;> cases closed <;> simp [step_spec, ownerOf, actionOf, LateWrites.claim]

def reportOf {E : Type} : Told E → LateWrites.Report E
  | .Again reason => .failed reason
  | .Damaged => .damaged
  | .Destroyed => .destroyed

theorem link_told_spec {E : Type} [Nonempty E] (failed : Option E) (damaged : Bool) :
    reportOf (told_spec failed damaged) = LateWrites.report failed damaged := by
  cases failed <;> cases damaged <;> rfl

def homeOf : Regions → LateWrites.Home
  | .Live => .live
  | .Retired => .retired
  | .Behind => .behind
  | .Absent => .absent

def cutOf : Cut → LateWrites.Cut
  | .Nothing => .none
  | .Object => .object
  | .Family => .family

theorem link_gone (cut : Cut) (regions : Regions) :
    gone cut regions ↔ LateWrites.Gone (cutOf cut) (homeOf regions) := by
  cases cut <;> cases regions <;> simp [gone, LateWrites.Gone, cutOf, homeOf]

def firstOf : BeforeCut → LateWrites.First
  | .Done => .done
  | .Puncture => .puncture
  | .Retry => .retry

theorem link_before_cut_spec (found : Regions) :
    firstOf (before_cut_spec found) = LateWrites.beforeCut (homeOf found) := by
  cases found <;> rfl

theorem link_after_failed_cut {E : Type} [Nonempty E] (reason : E) (retired : Option Bool) :
    after_failed_cut reason retired = LateWrites.recover reason retired := by
  cases retired with
  | none => simp [after_failed_cut, LateWrites.recover]
  | some answer => cases answer <;> simp [after_failed_cut, LateWrites.recover]

def probeOf : Probe → LateWrites.Probe
  | .Upload => .uploaded
  | .Punctured => .punctured
  | .Missing => .missing
  | .Present => .present

def evidenceOf : NameStep → LateWrites.Evidence
  | .GivenUp => .relinquished
  | .Lost => .lost
  | .Absent => .absent
  | .Unclaimed => .unclaimed

theorem link_name_spec (probe : Probe) (opens : Bool) :
    evidenceOf (name_spec probe opens) = LateWrites.nameDecision (probeOf probe) opens := by
  cases probe <;> cases opens <;> rfl

#print axioms link_step_spec
#print axioms link_told_spec
#print axioms link_gone
#print axioms link_before_cut_spec
#print axioms link_after_failed_cut
#print axioms link_name_spec
#print axioms LateWrites.ring_custody
#print axioms LateWrites.settled_iff
#print axioms LateWrites.destroyed_needs_every_key
#print axioms LateWrites.other_names_cannot_open

end RTDB.Link.late_writes
