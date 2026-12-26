import Std

/-! A complete observation of terminal revocations can add a principal.
It cannot forget an ordered revocation or replace the row under its principal. -/

set_option autoImplicit false

namespace RTDB.Read.RevocationDelta

def preserved (answer : Option Bool) : Prop :=
  match answer with
  | none => False
  | some same => same = true

variable {Key Row : Type} [DecidableEq Row]

def covers (held view : Key → Option Row) : Prop :=
  ∀ k row, held k = some row → preserved ((view k).map fun seen => decide (seen = row))

theorem covers_iff (held view : Key → Option Row) :
    covers held view ↔ ∀ k row, held k = some row → view k = some row := by
  unfold covers
  have one (value : Option Row) (row : Row) :
      preserved (value.map fun seen => decide (seen = row)) ↔ value = some row := by
    cases value <;> simp [preserved]
  simp only [one]

def addition (held view : Key → Option Row) (k : Key) : Option Row :=
  match held k with
  | none => view k
  | some _ => none

/-- Keeping the original receipt wherever one exists reconstructs the complete observation. -/
theorem reconstruct (held view : Key → Option Row) (complete : covers held view) :
    (fun k => (held k).or (addition held view k)) = view := by
  funext k
  cases h : held k with
  | none => simp [addition, h, Option.or]
  | some row => exact ((covers_iff held view).mp complete k row h).symm

omit [DecidableEq Row] in
/-- Replaying the same observation emits no second receipt for any principal. -/
theorem replay (view : Key → Option Row) : addition view view = fun _ => none := by
  funext k
  cases h : view k <;> simp [addition, h]

#print axioms covers_iff
#print axioms reconstruct
#print axioms replay

end RTDB.Read.RevocationDelta
