import RTDB.Link.Generated
import RTDB.Query.ExplicitSession

namespace RTDB.Link.session_admission

open RTDB.Query

theorem link_commit_accepted (decided : Option Bool) :
    commit_accepted decided ↔ ExplicitSession.commitAccepted decided := by
  rcases decided with _ | ⟨_ | _⟩ <;> simp [commit_accepted, ExplicitSession.commitAccepted]

#print axioms link_commit_accepted

theorem link_definition_bytes (name source zone : Nat) :
    definition_bytes name source zone = ExplicitSession.definitionBytes name source zone := by
  unfold definition_bytes ExplicitSession.definitionBytes
  omega

theorem link_schema_bytes (held capacity : Nat) :
    schema_bytes held capacity = ExplicitSession.withSchema held capacity := by
  unfold schema_bytes ExplicitSession.withSchema
  omega

#print axioms link_definition_bytes
#print axioms link_schema_bytes

theorem link_is_unrecorded (recorded tagged : Bool) :
    is_unrecorded recorded tagged ↔ ExplicitSession.missingPermit recorded tagged := by
  cases recorded <;> cases tagged <;> simp [is_unrecorded, vouched, ExplicitSession.missingPermit]

theorem link_truth_spec (yes no : Bool) :
    truth_spec yes no = ExplicitSession.settingValue yes no := by
  cases yes <;> cases no <;> simp [truth_spec, ExplicitSession.settingValue]

theorem link_says (read : Option Bool) (wanted : Bool) :
    says read wanted ↔ ExplicitSession.settingAgrees read wanted := by
  simp [says, ExplicitSession.settingAgrees]

#print axioms link_is_unrecorded
#print axioms link_truth_spec
#print axioms link_says

end RTDB.Link.session_admission
