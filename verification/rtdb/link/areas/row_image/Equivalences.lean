import RTDB.Link.Generated
import RTDB.Read.Visibility

namespace RTDB.Link.row_image

open RTDB.Read

private def dropOf : Visibility.DropQuery → DropQuery
  | .ignore => .Ignore
  | .checkBatch => .CheckBatch
  | .findWrite => .FindWrite

theorem link_drop_query_spec (labelled startsEmpty : Bool) :
    drop_query_spec labelled startsEmpty = dropOf (Visibility.dropQuery labelled startsEmpty) := by
  cases labelled <;> cases startsEmpty <;> simp [drop_query_spec, dropOf, Visibility.dropQuery]

theorem link_readable_predecessor (seen visible : Bool) :
    readable_predecessor seen visible ↔ Visibility.readablePredecessor seen visible := by
  cases seen <;> cases visible <;> simp [readable_predecessor, Visibility.readablePredecessor]

#print axioms link_readable_predecessor

theorem link_masks_change (ordinary visible predecessor : Bool) :
    masks_change ordinary visible predecessor ↔ Visibility.masksChange ordinary visible predecessor := by
  cases ordinary <;> cases visible <;> cases predecessor <;> simp [masks_change, Visibility.masksChange]

#print axioms link_drop_query_spec
#print axioms link_masks_change

theorem link_row_rule_spec (builtIn : Bool) (dropped : Option Bool) :
    row_rule_spec builtIn dropped ↔ Visibility.hasDeclaration builtIn dropped = true := by
  cases dropped with
  | none => simp [row_rule_spec, Visibility.hasDeclaration]
  | some value => cases value <;> simp [row_rule_spec, Visibility.hasDeclaration]

theorem link_missed_floor_spec (position least : Nat) :
    missed_floor_spec position least ↔ Visibility.missesFloor position least := by
  simp [missed_floor_spec, Visibility.missesFloor]

theorem link_sought_publication_spec (standing timed : Bool) :
    sought_publication_spec standing timed ↔ Visibility.seeksPublication standing timed := by
  cases standing <;> cases timed <;> simp [sought_publication_spec, Visibility.seeksPublication]

#print axioms link_row_rule_spec
#print axioms link_missed_floor_spec
#print axioms link_sought_publication_spec

theorem link_image_candidate_spec (declared put : Bool) :
    image_candidate_spec declared put ↔ Visibility.imageCandidate declared put = true := by
  simp [image_candidate_spec, Visibility.imageCandidate]

theorem link_hides_unlabelled_spec (governed byLabel : Bool) :
    hides_unlabelled_spec governed byLabel ↔ Visibility.hidesUnlabelled governed byLabel = true := by
  cases governed <;> cases byLabel <;> simp [hides_unlabelled_spec, Visibility.hidesUnlabelled]

/-- Only a put with a declared label column and a nonempty label supplies membership evidence. -/
theorem link_permits_image (declared put governed named held : Bool) :
    permits_image (if declared && put && governed && named then some held else none) ↔
      Visibility.imageAllowed .scoped declared put governed named held = true := by
  cases declared <;> cases put <;> cases governed <;> cases named <;> cases held <;>
    simp [permits_image, Visibility.imageAllowed, Visibility.imageCandidate, Visibility.hidesUnlabelled,
      Visibility.scopeFor, Visibility.allowsLabel]

#print axioms link_permits_image
#print axioms link_image_candidate_spec
#print axioms link_hides_unlabelled_spec

end RTDB.Link.row_image
