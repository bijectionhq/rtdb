import RTDB.Link.Generated
import RTDB.Read.Visibility

namespace RTDB.Link.row_image

open RTDB.Read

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
