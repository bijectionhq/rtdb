import RTDB.Core.History
import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

open RTDB.Core (Cut Incarnation)

inductive ReadBasis where
  | fresh
  | causal (token : Cut)
  | snapshot (requested : Cut)

structure ReadHead where
  invokedAt : Nat
  repliedAt : Nat
  cut : Cut

inductive ReadAnswer where
  | rows (cut : Cut) (encoded : List UInt8) (head : Option ReadHead)
  | causalPending
  | declaredLoss
  | rejectedBeforeAdmission

structure ObservedRead (Query : Type) where
  incarnation : Incarnation
  arrivedAt : Nat
  answeredAt : Nat
  query : Query
  basis : ReadBasis
  answer : ReadAnswer

private def matchesBasis (arrived answered : Nat) (cut : Cut) (head : Option ReadHead) : ReadBasis → Prop
  | .fresh => match head with
    | none => False
    | some seen => arrived < seen.invokedAt ∧ seen.invokedAt < seen.repliedAt ∧
        seen.repliedAt < answered ∧ seen.cut = cut
  | .causal token => token.incarnation = cut.incarnation ∧ token.through ≤ cut.through
  | .snapshot requested => requested = cut

private instance (arrived answered : Nat) (cut : Cut) (head : Option ReadHead) (basis : ReadBasis) :
    Decidable (matchesBasis arrived answered cut head basis) := by
  cases basis <;> unfold matchesBasis
  · cases head <;> infer_instance
  · infer_instance
  · infer_instance

private def hasCausalToken (incarnation : Incarnation) : ReadBasis → Prop
  | .causal token => token.incarnation = incarnation
  | _ => False

private instance (incarnation : Incarnation) (basis : ReadBasis) :
    Decidable (hasCausalToken incarnation basis) := by
  cases basis <;> unfold hasCausalToken <;> infer_instance

private def observable {Query : Type} (reference : Cut → Query → Option (List UInt8))
    (lost : Cut → Bool) (read : ObservedRead Query) : Prop :=
  read.arrivedAt < read.answeredAt ∧
  match read.answer with
  | .rows cut encoded head => read.incarnation = cut.incarnation ∧
      matchesBasis read.arrivedAt read.answeredAt cut head read.basis ∧ reference cut read.query = some encoded
  | .causalPending => hasCausalToken read.incarnation read.basis
  | .declaredLoss => match read.basis with
    | .causal token => token.incarnation = read.incarnation ∧ lost token = true
    | _ => False
  | .rejectedBeforeAdmission => True

private instance {Query : Type} (reference : Cut → Query → Option (List UInt8))
    (lost : Cut → Bool) (read : ObservedRead Query) : Decidable (observable reference lost read) := by
  unfold observable
  cases read.answer
  · infer_instance
  · infer_instance
  · cases read.basis <;> infer_instance
  · infer_instance

def reads {Query : Type} (reference : Cut → Query → Option (List UInt8))
    (lost : Cut → Bool) : Oracle (List (ObservedRead Query)) where
  name := .reads
  Holds := fun trace => ∀ read ∈ trace, observable reference lost read
  check := fun trace => trace.all fun read => decide (observable reference lost read)
  decides := by
    intro trace
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun trace => trace.any fun read =>
    match read.answer with
    | .rows .. => true
    | _ => false

private def cut : Cut := ⟨⟨Vector.replicate 32 1⟩, 7⟩
private def reference (observed : Cut) (key : UInt8) : Option (List UInt8) :=
  if observed = cut then some [key] else none
private def query (head : ReadHead) (encoded : List UInt8) : ObservedRead UInt8 :=
  ⟨cut.incarnation, 2, 5, 9, .fresh, .rows cut encoded (some head)⟩

example : (reads reference (fun _ => false)).check [query ⟨3, 4, cut⟩ [9]] = true := by decide

theorem cached_fresh_cut_rejected :
    (reads reference (fun _ => false)).check [query ⟨1, 4, cut⟩ [9]] = false := by decide

theorem unexpected_rows_rejected :
    (reads reference (fun _ => false)).check [query ⟨3, 4, cut⟩ [8]] = false := by decide

theorem causal_cut_below_token_rejected : (reads reference (fun _ => false)).check
    [{ query ⟨3, 4, cut⟩ [9] with basis := .causal { cut with through := 8 } }] = false := by decide

theorem unsupported_read_loss_rejected : (reads reference (fun _ => false)).check
    [{ query ⟨3, 4, cut⟩ [9] with basis := .causal cut, answer := .declaredLoss }] = false := by decide

example : (reads reference (fun token => token == cut)).check
    [{ query ⟨3, 4, cut⟩ [9] with basis := .causal cut, answer := .declaredLoss }] = true := by decide

end RTDB.System.Sim
