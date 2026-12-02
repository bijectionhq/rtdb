import Std

namespace RTDB.Query.DelegatedScan

def fragmentReply (answerAt : Nat → Answer) (coordinator worker : Nat)
    (privateEvents : List Event) : Option Answer :=
  if worker = coordinator ∧ privateEvents = [] then some (answerAt worker) else none

theorem successful_fragment_agrees_with_capture (answerAt : Nat → Answer)
    (coordinator worker : Nat) (privateEvents : List Event) (answer : Answer)
    (served : fragmentReply answerAt coordinator worker privateEvents = some answer) :
    answerAt coordinator = answer := by
  by_cases admitted : worker = coordinator ∧ privateEvents = []
  · simpa [fragmentReply, admitted, admitted.1] using served
  · simp [fragmentReply, admitted] at served

theorem refusal_falls_back_to_captured_answer (answerAt : Nat → Answer)
    (coordinator worker : Nat) (privateEvents : List Event) :
    (fragmentReply answerAt coordinator worker privateEvents).getD (answerAt coordinator) =
      answerAt coordinator := by
  cases reply : fragmentReply answerAt coordinator worker privateEvents with
  | none => rfl
  | some answer =>
    exact (successful_fragment_agrees_with_capture answerAt coordinator worker privateEvents answer reply).symm

private def historicalAnswerAt (applied : Nat) : Option Nat :=
  if 2 ≤ applied then none else some 10

theorem advancing_only_worker_can_change_a_historical_answer :
    fragmentReply historicalAnswerAt 1 1 ([] : List Nat) ≠
      some (historicalAnswerAt 2) := by decide

#print axioms successful_fragment_agrees_with_capture
#print axioms refusal_falls_back_to_captured_answer
#print axioms advancing_only_worker_can_change_a_historical_answer

end RTDB.Query.DelegatedScan
