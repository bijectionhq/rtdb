import Std

/-! Which text statistics must be corrected when a transaction erases source versions.
A retained checkpoint makes the partial lookup unnecessary.
The checkpoint path requires live history at every checkpoint, including those before the last.
-/

namespace RTDB.Erase.TextErase

def markVersion (txId : Int) : Int := max 0 txId

theorem mark_monotone {earlier later : Int} (ordered : earlier ≤ later) :
    markVersion earlier ≤ markVersion later := by
  simp only [markVersion, Int.max_def]
  split <;> split <;> omega

def held (epochs : Bool) (partials : Option Bool) : Prop :=
  epochs = true ∨ partials = some true

def asksPartials (epochs : Bool) : Prop := epochs = false

theorem asks_exactly_when_needed (epochs : Bool) :
    asksPartials epochs ↔ ¬ held epochs none := by
  cases epochs <;> simp [asksPartials, held]

theorem lazy_lookup_preserves_holding (epochs partials : Bool) (queried : Bool)
    (request : queried = true ↔ asksPartials epochs) :
    held epochs (if queried then some partials else none) ↔ epochs = true ∨ partials = true := by
  cases epochs <;> cases queried <;> simp [held, asksPartials] at *

def corrects (retired : Nat) : Prop := retired ≠ 0

theorem partial_correction_has_source {α : Type} (sources : List α) :
    corrects sources.length ↔ sources ≠ [] := by
  cases sources <;> simp [corrects]

def everyLive (history : List Bool) : Prop := ∀ b ∈ history, b = true

def stillLive (before live : Bool) : Prop := before = true ∧ live = true

theorem preserves_prefix (history : List Bool) (before live : Bool)
    (prior : before = true ↔ everyLive history) :
    stillLive before live ↔ everyLive (history ++ [live]) := by
  rw [stillLive, prior]
  simp [everyLive, or_imp, forall_and]

theorem fold_history (history : List Bool) (before : Bool) :
    history.foldl (· && ·) before = true ↔ before = true ∧ everyLive history := by
  induction history generalizing before with
  | nil => simp [everyLive]
  | cons live rest ih => cases live <;> simp [ih, everyLive, and_assoc]

theorem lost_history_refuses (earlier later : List Bool) :
    (earlier ++ false :: later).foldl (· && ·) true ≠ true := by
  intro accepted
  have bad := ((fold_history (earlier ++ false :: later) true).mp accepted).2 false (by simp)
  contradiction

end RTDB.Erase.TextErase
