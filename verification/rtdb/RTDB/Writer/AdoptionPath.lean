import Std

set_option autoImplicit false

/-! An inherited cut can prove an adoption only through the requested ancestor.
The edge entering that ancestor still needs an indexed child.
The lineage reader supplies the cumulative upper bound of all births crossed so far. -/

namespace RTDB.Writer.AdoptionPath

def remaining (required : Option Nat) (node : Nat) : Option Nat :=
  match required with
  | none => none
  | some target => if target = node then none else some target

def needsChild (required : Option Nat) : Prop := required ≠ none

def edge (required : Option Nat) (child : Option Bool) : Prop :=
  child = some true ∨ required = none

def cut (bound inherited : Nat) : Nat := min bound inherited

def advance (required : Option Nat) (child : Option Bool) (parent bound inherited : Nat) :
    Option (Option Nat × Nat) :=
  if required = none ∨ child = some true then
    some (remaining required parent, cut bound inherited)
  else none

def finish {T : Type} (required : Option Nat) (path : T) : Option T :=
  match required with
  | none => some path
  | some _ => none

theorem missing_edge_refused (required : Option Nat) (child : Option Bool)
    (parent bound inherited : Nat) (needed : needsChild required) (absent : child ≠ some true) :
    ¬ edge required child ∧ advance required child parent bound inherited = none := by
  unfold needsChild at needed
  simp [edge, advance, absent, needed]

theorem advanced_cut_is_bounded {required rest : Option Nat} {child : Option Bool}
    {parent bound inherited projected : Nat}
    (ok : advance required child parent bound inherited = some (rest, projected)) :
    edge required child ∧ rest = remaining required parent ∧
      projected ≤ bound ∧ projected ≤ inherited := by
  unfold advance at ok
  split at ok
  · rename_i held
    obtain ⟨rfl, rfl⟩ := Prod.mk.inj (Option.some.inj ok)
    exact ⟨or_comm.mp held, rfl, Nat.min_le_left _ _, Nat.min_le_right _ _⟩
  · contradiction

theorem only_the_requested_parent_completes {T : Type} (path : T) (target node : Nat) :
    finish (remaining (some target) node) path = some path ↔ target = node := by
  by_cases same : target = node <;> simp [remaining, same, finish]

theorem no_later_edge_required (child : Option Bool) (parent bound inherited : Nat) :
    advance none child parent bound inherited = some (none, cut bound inherited) := by
  simp [advance, remaining]

end RTDB.Writer.AdoptionPath
