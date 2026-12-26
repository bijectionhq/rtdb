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

/-- The descriptor walk bounds both the received bytes and the decoded allocation. -/
def decoderBudget (tooMany : Bool) (frame memory : Nat) : Prop :=
  tooMany = false ∧ frame ≤ 67108864 ∧ memory ≤ 134217728

def committedPage (complete speculative audit : Bool) (answers : Nat) : Prop :=
  complete = true ∧ speculative = false ∧ audit = false ∧ answers = 1

def primaryPayload (bytes : Nat) (rankedResume rankedMeta : Bool) : Prop :=
  0 < bytes ∧ rankedResume = false ∧ rankedMeta = false

/-- Every part of an admitted frame fits separately.
A repeated field that exceeds its limit in either part cannot be hidden by a smaller sibling. -/
theorem child_budget {left right : Bool} {frame memory childFrame childMemory : Nat}
    (whole : decoderBudget (left || right) frame memory)
    (wire : childFrame ≤ frame) (allocation : childMemory ≤ memory) :
    decoderBudget right childFrame childMemory := by
  obtain ⟨counts, bytes, space⟩ := whole
  refine ⟨?_, Nat.le_trans wire bytes, Nat.le_trans allocation space⟩
  cases right <;> simp_all

/-- On a PrimaryRows page neither an extra answer nor either ranked field can supply a second cursor. -/
theorem one_primary_answer {complete speculative audit rankedResume rankedMeta : Bool} {answers bytes : Nat}
    (page : committedPage complete speculative audit answers)
    (rows : primaryPayload bytes rankedResume rankedMeta) :
    answers = 1 ∧ 0 < bytes ∧ (speculative || audit || rankedResume || rankedMeta) = false := by
  obtain ⟨_, hs, ha, count⟩ := page
  obtain ⟨positive, hr, hm⟩ := rows
  exact ⟨count, positive, by simp [hs, ha, hr, hm]⟩

#print axioms child_budget
#print axioms one_primary_answer

end RTDB.Read.WireEvidence
