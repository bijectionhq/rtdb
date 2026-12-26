import RTDB.Link.Generated
import RTDB.Query.ExplicitSession

namespace RTDB.Link.loss_told

open RTDB.Query

private def newestOf : ExplicitSession.FileEvidence → Newest
  | .unasked => .NotAsked
  | .retained => .Reads
  | .replaced => .Replaced
  | .unknown => .Unknown

private def toldOf : ExplicitSession.FileReport → Told
  | .original => .Loss
  | .retry => .Replaced
  | .unsettled => .Unsettled

theorem link_file_at_root_spec {F : Type} [Nonempty F] (head database : Nat) (file : F) :
    file_at_root_spec head database file = ExplicitSession.fileAtRoot head database file := by
  simp [file_at_root_spec, ExplicitSession.fileAtRoot, eq_comm]

theorem link_newest_answer_spec {E : Type} [Nonempty E] (answer : Except E Bool) :
    newest_answer_spec answer = newestOf (ExplicitSession.fileEvidence answer) := by
  cases answer with
  | error reason => rfl
  | ok reads => cases reads <;> simp [newest_answer_spec, newestOf, ExplicitSession.fileEvidence]

theorem link_told_spec (gone : Bool) (evidence : ExplicitSession.FileEvidence) :
    told_spec gone (newestOf evidence) = toldOf (ExplicitSession.fileReport gone evidence) := by
  cases gone <;> cases evidence <;>
    simp [told_spec, newestOf, toldOf, ExplicitSession.fileReport]

#print axioms link_file_at_root_spec
#print axioms link_newest_answer_spec
#print axioms link_told_spec

end RTDB.Link.loss_told
