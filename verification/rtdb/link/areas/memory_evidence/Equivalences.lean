import RTDB.Link.Generated
import RTDB.Writer.MemoryEvidence

namespace RTDB.Link.memory_evidence

def admissionOf : Admission → RTDB.Writer.MemoryEvidence.Admission
  | .Unavailable => .unavailable
  | .Regressed => .regressed
  | .Conflict => .conflict
  | .Ready => .ready

theorem link_admission_spec (live matchesLog occupied : Bool) :
    admissionOf (admission_spec live matchesLog occupied) =
      RTDB.Writer.MemoryEvidence.admission live matchesLog occupied := by
  cases live <;> cases matchesLog <;> cases occupied <;> rfl

#print axioms link_admission_spec

theorem link_same_log_spec (local_request : Bool) (requested_head : Bool) :
    same_log_spec local_request requested_head ↔ RTDB.Writer.MemoryEvidence.sameLog local_request requested_head := by
  simp [same_log_spec, RTDB.Writer.MemoryEvidence.sameLog]

#print axioms link_same_log_spec

theorem link_successor_spec (head : Nat) (through : Nat) :
    successor_spec head through ↔ RTDB.Writer.MemoryEvidence.successor head through := by
  unfold successor_spec RTDB.Writer.MemoryEvidence.successor
  omega

#print axioms link_successor_spec

theorem link_can_install_spec (adjacent : Bool) (later : Bool) (predecessor : Bool) :
    can_install_spec adjacent later predecessor ↔ RTDB.Writer.MemoryEvidence.canInstall adjacent later predecessor := by
  simp [and_assoc, can_install_spec, RTDB.Writer.MemoryEvidence.canInstall]

#print axioms link_can_install_spec

theorem link_ancestor (raw : Bool) (position birth : Nat) :
    ancestor raw position birth ↔ RTDB.Writer.MemoryEvidence.inheritedCut raw position birth := by
  rfl

#print axioms link_ancestor

theorem link_flags (raw ended here inherited : Bool) :
    flags raw ended here inherited = RTDB.Writer.MemoryEvidence.pageFlags raw ended here inherited := by
  cases raw <;> cases ended <;> cases here <;> cases inherited <;> rfl

#print axioms link_flags

theorem link_contribution (own namesKeys : Bool) :
    contribution own namesKeys = RTDB.Writer.MemoryEvidence.contribution own namesKeys := by
  cases own <;> cases namesKeys <;> rfl

#print axioms link_contribution

theorem link_advanced (now prior : Nat × Nat) :
    advanced now prior ↔ RTDB.Writer.MemoryEvidence.advanced now prior := by
  rfl

#print axioms link_advanced

theorem link_same_encoding (current leftFirst rightFirst : Bool) (prior : Option Bool) :
    same_encoding current leftFirst rightFirst prior ↔
      RTDB.Writer.MemoryEvidence.sameEncoding current leftFirst rightFirst prior := by
  simp [same_encoding, RTDB.Writer.MemoryEvidence.sameEncoding, and_assoc]

#print axioms link_same_encoding

end RTDB.Link.memory_evidence
