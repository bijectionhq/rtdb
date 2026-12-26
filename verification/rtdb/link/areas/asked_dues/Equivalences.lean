import RTDB.Link.Generated
import RTDB.Erase.AskedDues

namespace RTDB.Link.asked_dues

open RTDB.Erase

theorem link_relative_spec (asker database : Nat) :
    relative_spec asker database ↔ AskedDues.otherDatabase asker database := by
  simp [relative_spec, AskedDues.otherDatabase]

theorem link_same_founder_spec (first second : Nat) :
    same_founder_spec first second ↔ AskedDues.sharedFounder first second := by
  simp [same_founder_spec, AskedDues.sharedFounder]

theorem link_attachment_spec (attaching attached : Bool) :
    attachment_spec attaching attached ↔ AskedDues.forkHandoff attaching attached = true := by
  simp [attachment_spec, AskedDues.forkHandoff]

theorem link_departure_spec (moved handoff : Bool) :
    departure_spec moved handoff ↔ AskedDues.leftPool moved handoff = true := by
  simp [departure_spec, AskedDues.leftPool]

#print axioms link_relative_spec
#print axioms link_same_founder_spec
#print axioms link_attachment_spec
#print axioms link_departure_spec

theorem link_remote_request_spec (ownPool : Bool) (works limit : Nat) :
    remote_request_spec ownPool works limit ↔ AskedDues.remoteRequest ownPool works limit = true := by
  cases ownPool <;> simp [remote_request_spec, AskedDues.remoteRequest, and_assoc]

theorem link_ended (own terminal : Bool) :
    ended own terminal ↔ AskedDues.localEnd own terminal = true := by
  cases own <;> cases terminal <;> simp [ended, AskedDues.localEnd]

theorem link_self_end_spec (observed : Option Bool) :
    self_end_spec observed ↔ AskedDues.selfEnd observed = true := by
  cases observed with
  | none => simp [self_end_spec, AskedDues.selfEnd]
  | some ended => cases ended <;> simp [self_end_spec, AskedDues.selfEnd]

def kinshipOf (disposed same : Bool) : Kinship :=
  if disposed then .Disposed else .Compared same

theorem link_relative_permitted_spec (disposed same : Bool) :
    relative_permitted_spec (kinshipOf disposed same) ↔ AskedDues.familyPermits disposed same = true := by
  cases disposed <;> cases same <;> simp [relative_permitted_spec, kinshipOf, AskedDues.familyPermits]

theorem link_gone (birth : Option Bool) :
    gone birth ↔ AskedDues.disposed birth = true := by
  cases birth with
  | none => simp [gone, AskedDues.disposed]
  | some present => cases present <;> simp [gone, AskedDues.disposed]

def reviewOf : AskedDues.Review → Review
  | .covered => .Covered
  | .family same => .Family same
  | .withoutBirth terminal => .WithoutBirth terminal

theorem link_may_review (evidence : AskedDues.Review) :
    may_review (reviewOf evidence) ↔ AskedDues.mayReview evidence = true := by
  cases evidence with
  | covered => simp [reviewOf, may_review, AskedDues.mayReview]
  | family same => cases same <;> simp [reviewOf, may_review, AskedDues.mayReview]
  | withoutBirth terminal =>
    cases terminal with
    | none => simp [reviewOf, may_review, AskedDues.mayReview]
    | some ended => cases ended <;> simp [reviewOf, may_review, AskedDues.mayReview]

#print axioms link_remote_request_spec
#print axioms link_ended
#print axioms link_self_end_spec
#print axioms link_relative_permitted_spec
#print axioms link_gone
#print axioms link_may_review

end RTDB.Link.asked_dues
