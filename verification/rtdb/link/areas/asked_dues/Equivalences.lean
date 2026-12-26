import RTDB.Link.Generated
import RTDB.Erase.AskedDues

namespace RTDB.Link.asked_dues

open RTDB.Erase

theorem link_remote_request_spec (ownPool : Bool) (works limit : Nat) :
    remote_request_spec ownPool works limit ↔ AskedDues.remoteRequest ownPool works limit = true := by
  cases ownPool <;> simp [remote_request_spec, AskedDues.remoteRequest, and_assoc]

theorem link_ended (own terminal : Bool) :
    ended own terminal ↔ AskedDues.localEnd own terminal = true := by
  cases own <;> cases terminal <;> simp [ended, AskedDues.localEnd]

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
#print axioms link_gone
#print axioms link_may_review

end RTDB.Link.asked_dues
