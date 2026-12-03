import RTDB.Core.History
import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

open RTDB.Core (Cut Digest Incarnation RetryKey)

inductive WriteAnswer where
  | success (answerAt : Nat) (cut : Cut) (result : List UInt8)
  | refused (code : String)
  | unknown

structure WriteAttempt where
  request : Nat
  incarnation : Incarnation
  key : Option RetryKey
  body : Digest
  answer : Option WriteAnswer

structure CommittedWrite where
  request : Nat
  cut : Cut
  key : Option RetryKey
  body : Digest
  result : List UInt8
  observedAt : Nat

structure WriteOutcomes where
  attempts : List WriteAttempt
  commits : List CommittedWrite

private def sameOperation (left : Nat) (leftKey : Option RetryKey)
    (right : Nat) (rightKey : Option RetryKey) : Bool :=
  match leftKey, rightKey with
  | some leftKey, some rightKey => leftKey == rightKey
  | none, none => left == right
  | _, _ => false

private def consistent (first second : CommittedWrite) : Prop :=
  first.cut.incarnation = second.cut.incarnation →
  sameOperation first.request first.key second.request second.key = true →
  first.cut.through = second.cut.through ∧ first.body = second.body ∧ first.result = second.result

private instance (first second : CommittedWrite) : Decidable (consistent first second) := by
  unfold consistent
  infer_instance

private def supports (attempt : WriteAttempt) (answerAt : Nat) (cut : Cut) (result : List UInt8)
    (commit : CommittedWrite) : Prop :=
  sameOperation attempt.request attempt.key commit.request commit.key = true ∧
  commit.cut.incarnation = attempt.incarnation ∧ commit.cut = cut ∧
  commit.body = attempt.body ∧ commit.result = result ∧ commit.observedAt < answerAt

private instance (attempt : WriteAttempt) (answerAt : Nat) (cut : Cut) (result : List UInt8)
    (commit : CommittedWrite) : Decidable (supports attempt answerAt cut result commit) := by
  unfold supports
  infer_instance

private def validAnswer (commits : List CommittedWrite) (attempt : WriteAttempt) : Prop :=
  match attempt.answer with
  | none => False
  | some (.success answerAt cut result) => ∃ commit ∈ commits, supports attempt answerAt cut result commit
  | some (.refused _) => ∀ commit ∈ commits, commit.request ≠ attempt.request
  | some .unknown => True

private def checkAnswer (commits : List CommittedWrite) (attempt : WriteAttempt) : Bool :=
  match attempt.answer with
  | none => false
  | some (.success answerAt cut result) => commits.any fun commit => decide (supports attempt answerAt cut result commit)
  | some (.refused _) => commits.all fun commit => decide (commit.request ≠ attempt.request)
  | some .unknown => true

private theorem checkAnswer_iff (commits : List CommittedWrite) (attempt : WriteAttempt) :
    checkAnswer commits attempt = true ↔ validAnswer commits attempt := by
  cases answer : attempt.answer with
  | none => simp [checkAnswer, validAnswer, answer]
  | some reply => cases reply <;> simp [checkAnswer, validAnswer, answer, List.any_eq_true]

def writeOutcomes : Oracle WriteOutcomes where
  name := .outcomes
  Holds := fun trace =>
    (∀ first ∈ trace.commits, ∀ second ∈ trace.commits, consistent first second) ∧
    ∀ attempt ∈ trace.attempts, validAnswer trace.commits attempt
  check := fun trace =>
    (trace.commits.all fun first => trace.commits.all fun second => decide (consistent first second)) &&
    trace.attempts.all (checkAnswer trace.commits)
  decides := by
    intro trace
    simp only [Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq, checkAnswer_iff]
  antecedent := fun trace => !trace.attempts.isEmpty

private def testCut : Cut := ⟨⟨Vector.replicate 32 1⟩, 7⟩
private def testKey : Option RetryKey := some ⟨"client", "transfer"⟩
private def testBody : Digest := Vector.replicate 32 2
private def original : CommittedWrite := ⟨1, testCut, testKey, testBody, [3], 10⟩
private def retry (result : List UInt8) : WriteAttempt :=
  ⟨2, testCut.incarnation, testKey, testBody, some (.success 11 testCut result)⟩

example : writeOutcomes.check ⟨[retry [3]], [original]⟩ = true := by decide

theorem duplicate_key_effect_rejected : writeOutcomes.check
    ⟨[retry [3]], [original, { original with request := 2, cut := { testCut with through := 8 } }]⟩ = false := by
  decide

theorem changed_retry_result_rejected : writeOutcomes.check ⟨[retry [4]], [original]⟩ = false := by decide

theorem early_write_answer_rejected : writeOutcomes.check
    ⟨[retry [3]], [{ original with observedAt := 12 }]⟩ = false := by decide

example : writeOutcomes.check
    ⟨[{ retry [3] with answer := some (.refused "rtdb/idempotency-conflict") }], [original]⟩ = true := by
  decide

example : writeOutcomes.check
    ⟨[{ retry [3] with request := 1, answer := some (.refused "rtdb/overloaded") }], [original]⟩ = false := by
  decide

end RTDB.System.Sim
