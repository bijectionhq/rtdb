import Std

set_option autoImplicit false

/-! Family capture starts from a closed child index and waits for one coherent keeper cut per member.
The elapsed wait can trigger a takeover request but supplies no evidence about the cut. -/

namespace RTDB.Writer.HoldCapture

def children {T : Type} (indexed : T) : Option Bool → Option T
  | some true => some indexed
  | some false | none => none

theorem exact_children {T : Type} (indexed returned : T) (coverage : Option Bool) :
    children indexed coverage = some returned ↔ coverage = some true ∧ indexed = returned := by
  cases coverage with
  | none => simp [children]
  | some complete => cases complete <;> simp [children]

def probeIssuer (foreign first : Bool) : Prop := foreign = true ∧ first = true

theorem no_second_probe (foreign : Bool) : ¬ probeIssuer foreign false := by
  simp [probeIssuer]

def restoreFailure {E : Type} (contended : Bool) (refusal : E) : Option E :=
  if !contended then some refusal else none

theorem only_contention_retries {E : Type} (contended : Bool) (refusal : E) :
    restoreFailure contended refusal = none ↔ contended = true := by
  cases contended <;> simp [restoreFailure]

inductive CutPair where
  | cold (stored through : Nat)
  | hot (observed : Option Nat) (segment : Nat)
  | changed

def streamSettles (pair : CutPair) (isScoped : Bool) (lease : Option Nat) (epoch : Nat)
    (covered : Bool) : Prop :=
  match pair with
  | .cold stored through => stored = through
  | .hot observed segment =>
      observed = some segment ∧
        (covered = true ∨ (isScoped = true ∧ ∃ held, lease = some held ∧ held < epoch))
  | .changed => False

theorem opening_needs_a_matching_successor (observed : Option Nat) (segment : Nat)
    (isScoped : Bool) (held epoch : Nat) :
    streamSettles (.hot observed segment) isScoped (some held) epoch false ↔
      observed = some segment ∧ isScoped = true ∧ held < epoch := by
  simp [streamSettles]

theorem coverage_cannot_repair_a_changed_cut (isScoped : Bool) (lease : Option Nat) (epoch : Nat) :
    ¬ streamSettles .changed isScoped lease epoch true ∧
    ∀ stored through, stored ≠ through → ¬ streamSettles (.cold stored through) isScoped lease epoch true := by
  simp [streamSettles]

end RTDB.Writer.HoldCapture
