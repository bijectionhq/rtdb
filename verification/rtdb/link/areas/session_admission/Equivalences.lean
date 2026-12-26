import RTDB.Link.Generated
import RTDB.Query.ExplicitSession

namespace RTDB.Link.session_admission

open RTDB.Query

theorem link_contains_id_spec (start stop identity : Nat) :
    contains_id_spec start stop identity ↔ ExplicitSession.sliceContains start stop identity := by
  simp [contains_id_spec, ExplicitSession.sliceContains]

theorem link_has_slice_spec (index count : Nat) :
    has_slice_spec index count ↔ ExplicitSession.readerIndex index count := by
  unfold has_slice_spec ExplicitSession.readerIndex
  omega

#print axioms link_contains_id_spec
#print axioms link_has_slice_spec

theorem link_portal_row (singlePageRows : Option Nat) :
    portal_row singlePageRows ↔ ExplicitSession.portalRow singlePageRows := by
  cases singlePageRows <;> simp [portal_row, ExplicitSession.portalRow]

theorem link_needs_ingest (decoded : Option Bool) :
    needs_ingest decoded ↔ ExplicitSession.needsIngest decoded := by
  cases decoded <;> simp [needs_ingest, ExplicitSession.needsIngest]

#print axioms link_portal_row
#print axioms link_needs_ingest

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

theorem link_duration_allowed (seconds nanos : Int) :
    duration_allowed seconds nanos ↔ ExplicitSession.durationAllowed seconds nanos := by
  unfold duration_allowed ExplicitSession.durationAllowed
  omega

theorem link_timeout_enabled_spec (seconds nanos : Nat) :
    timeout_enabled_spec seconds nanos ↔ ExplicitSession.timeoutEnabled seconds nanos := by
  unfold timeout_enabled_spec ExplicitSession.timeoutEnabled
  omega

theorem link_enabled_micros_spec (micros : Nat) :
    enabled_micros_spec micros = ExplicitSession.sqlTimeout micros := by
  cases micros <;> simp [enabled_micros_spec, ExplicitSession.sqlTimeout]

#print axioms link_duration_allowed
#print axioms link_timeout_enabled_spec
#print axioms link_enabled_micros_spec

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
