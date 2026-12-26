import Std

/-! The unwitnessed read rule in spec/read.allium applies to the answer and every fusion component. -/

namespace RTDB.Read.WireEvidence

def reusable (answer recipe : Nat) (contributors : Bool) : Prop :=
  0 < answer ∨ 0 < recipe ∨ contributors = true

def permitted (unwitnessed recorded : Bool) : Prop :=
  unwitnessed = true → recorded = false

inductive Dependency where
  | derived
  | placeWide
  | unwitnessed

/-- Mode agreement is checked on each stated footprint.
An absent dependency carries no marker and remains subject to structural validation. -/
def footprintPermitted (unwitnessed : Bool) (dependency : Option Dependency) : Prop :=
  match dependency with
  | some .unwitnessed => unwitnessed = true
  | _ => unwitnessed = false

structure Component where
  answer : Nat
  recipe : Nat
  contributors : Bool

/-- The caller projects the answer first, then all its fusion components.
A single reusable component suffices to refuse the entire unwitnessed response. -/
theorem every_component_empty (parts : List Component) (recorded : Bool)
    (projection : recorded = true ↔ ∃ p ∈ parts, reusable p.answer p.recipe p.contributors)
    (accepted : permitted true recorded) :
    ∀ p ∈ parts, p.answer = 0 ∧ p.recipe = 0 ∧ p.contributors = false := by
  intro p member
  have empty : ¬ reusable p.answer p.recipe p.contributors := by
    intro evidence
    have present := projection.mpr ⟨p, member, evidence⟩
    exact Bool.noConfusion (present.symm.trans (accepted rfl))
  cases h : p.contributors <;> simp [reusable, h] at empty ⊢ <;> omega

/-- A page accepted for an unwitnessed read cannot present a record or a place-wide dependency.
An answer with no footprints still has to satisfy the record rule. -/
theorem unwitnessed_answer (parts : List Component) (recorded : Bool) (footprints : List (Option Dependency))
    (projection : recorded = true ↔ ∃ p ∈ parts, reusable p.answer p.recipe p.contributors)
    (accepted : permitted true recorded)
    (agreement : ∀ d ∈ footprints, footprintPermitted true d) :
    (∀ p ∈ parts, p.answer = 0 ∧ p.recipe = 0 ∧ p.contributors = false) ∧
    (∀ d ∈ footprints, d = some .unwitnessed) := by
  refine ⟨every_component_empty parts recorded projection accepted, ?_⟩
  intro d member
  have mark := agreement d member
  cases d with
  | none => simp [footprintPermitted] at mark
  | some dep => cases dep <;> simp [footprintPermitted] at mark ⊢

end RTDB.Read.WireEvidence
