import RTDB.Link.Generated
import RTDB.Writer.AdoptionPath

namespace RTDB.Link.adoption_path

open RTDB.Writer

theorem link_pending (required : Option Nat) (node : Nat) :
    pending required node = AdoptionPath.remaining required node := by
  cases required <;> simp [pending, AdoptionPath.remaining]

theorem link_needs_child_spec (required : Option Nat) :
    needs_child_spec required ↔ AdoptionPath.needsChild required := by
  cases required <;> simp [needs_child_spec, AdoptionPath.needsChild]

theorem link_admitted (required : Option Nat) (child : Option Bool) :
    admitted required child ↔ AdoptionPath.edge required child := by
  cases required <;> simp [admitted, AdoptionPath.edge]

theorem link_project (bound inherited : Nat) :
    project bound inherited = AdoptionPath.cut bound inherited := by
  unfold project AdoptionPath.cut
  split <;> omega

theorem link_advance_spec (required : Option Nat) (child : Option Bool) (parent bound inherited : Nat) :
    advance_spec required child parent bound inherited =
      AdoptionPath.advance required child parent bound inherited := by
  by_cases live : child = some true <;> cases required <;>
    simp [advance_spec, admitted, link_pending, link_project, AdoptionPath.advance, live]

theorem link_finish_spec {T : Type} [Nonempty T] (required : Option Nat) (path : T) :
    finish_spec required path = AdoptionPath.finish required path := by
  cases required <;> simp [finish_spec, AdoptionPath.finish]

#print axioms link_pending
#print axioms link_needs_child_spec
#print axioms link_admitted
#print axioms link_project
#print axioms link_advance_spec
#print axioms link_finish_spec
#print axioms AdoptionPath.missing_edge_refused
#print axioms AdoptionPath.advanced_cut_is_bounded
#print axioms AdoptionPath.only_the_requested_parent_completes
#print axioms AdoptionPath.no_later_edge_required

end RTDB.Link.adoption_path
