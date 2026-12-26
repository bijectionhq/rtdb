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

#print axioms link_image_candidate_spec
#print axioms link_hides_unlabelled_spec

end RTDB.Link.row_image
