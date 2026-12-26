import RTDB.Link.Generated
import RTDB.Read.WireEvidence

namespace RTDB.Link.wire_evidence

open RTDB.Read.WireEvidence

theorem link_has_record (answer recipe : Nat) (contributors : Bool) :
    has_record answer recipe contributors ↔ reusable answer recipe contributors := by
  simp [has_record, reusable, or_assoc]

theorem link_permits_record (unwitnessed recorded : Bool) :
    permits_record unwitnessed recorded ↔ permitted unwitnessed recorded := by
  cases unwitnessed <;> cases recorded <;> simp [permits_record, permitted]

def dependencyOf : FootprintEvidence → Dependency
  | .Derived => .derived
  | .PlaceWide => .placeWide
  | .Unwitnessed => .unwitnessed

theorem link_permits_footprint (unwitnessed : Bool) (dependency : Option FootprintEvidence) :
    permits_footprint unwitnessed dependency ↔ footprintPermitted unwitnessed (dependency.map dependencyOf) := by
  cases dependency with
  | none => cases unwitnessed <;> simp [permits_footprint, footprintPermitted]
  | some dep =>
    cases dep <;> cases unwitnessed <;> simp [permits_footprint, footprintPermitted, dependencyOf]

theorem admitted_parts_are_empty (parts : List Component) (recorded : Bool)
    (projection : recorded = true ↔ ∃ p ∈ parts, has_record p.answer p.recipe p.contributors)
    (accepted : permits_record true recorded) :
    ∀ p ∈ parts, p.answer = 0 ∧ p.recipe = 0 ∧ p.contributors = false := by
  refine every_component_empty parts recorded ?_ ((link_permits_record _ _).mp accepted)
  simpa only [link_has_record] using projection

theorem admitted_answer_has_no_witness (parts : List Component) (recorded : Bool)
    (footprints : List (Option FootprintEvidence))
    (projection : recorded = true ↔ ∃ p ∈ parts, has_record p.answer p.recipe p.contributors)
    (accepted : permits_record true recorded)
    (agreement : ∀ d ∈ footprints, permits_footprint true d) :
    (∀ p ∈ parts, p.answer = 0 ∧ p.recipe = 0 ∧ p.contributors = false) ∧
    (∀ d ∈ footprints, d = some .Unwitnessed) := by
  have whole : ∀ d ∈ footprints.map (Option.map dependencyOf), footprintPermitted true d := by
    intro d member
    obtain ⟨wire, present, rfl⟩ := List.mem_map.mp member
    exact (link_permits_footprint true wire).mp (agreement wire present)
  have records : recorded = true ↔ ∃ p ∈ parts, reusable p.answer p.recipe p.contributors := by
    simpa only [link_has_record] using projection
  obtain ⟨empty, marked⟩ := unwitnessed_answer parts recorded _ records ((link_permits_record _ _).mp accepted) whole
  refine ⟨empty, ?_⟩
  intro d member
  have mark := marked (d.map dependencyOf) (List.mem_map.mpr ⟨d, member, rfl⟩)
  cases d with
  | none => simp at mark
  | some dep => cases dep <;> simp [dependencyOf] at mark ⊢

theorem link_within_budget (many : Bool) (frame memory : Nat) :
    within_budget many frame memory ↔ decoderBudget many frame memory := by
  cases many <;> simp [within_budget, decoderBudget, and_assoc]

theorem link_one_page (complete speculative audit : Bool) (answers : Nat) :
    one_page complete speculative audit answers ↔ committedPage complete speculative audit answers := by
  cases complete <;> cases speculative <;> cases audit <;> simp [one_page, committedPage]

theorem link_primary_rows (bytes : Nat) (resume metadata : Bool) :
    primary_rows bytes resume metadata ↔ primaryPayload bytes resume metadata := by
  cases resume <;> cases metadata <;> simp [primary_rows, primaryPayload]

theorem admitted_child_fits (left right : Bool) (frame memory childFrame childMemory : Nat)
    (accepted : within_budget (left || right) frame memory)
    (wire : childFrame ≤ frame) (allocation : childMemory ≤ memory) :
    within_budget right childFrame childMemory := by
  exact (link_within_budget _ _ _).mpr (child_budget ((link_within_budget _ _ _).mp accepted) wire allocation)

#print axioms link_within_budget
#print axioms link_one_page
#print axioms link_primary_rows
#print axioms admitted_child_fits
#print axioms link_has_record
#print axioms link_permits_record
#print axioms link_permits_footprint
#print axioms admitted_parts_are_empty
#print axioms admitted_answer_has_no_witness

end RTDB.Link.wire_evidence
