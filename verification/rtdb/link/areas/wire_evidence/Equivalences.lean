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

#print axioms link_has_record
#print axioms link_permits_record
#print axioms link_permits_footprint
#print axioms admitted_parts_are_empty
#print axioms admitted_answer_has_no_witness

end RTDB.Link.wire_evidence
