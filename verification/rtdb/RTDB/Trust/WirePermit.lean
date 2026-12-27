import RTDB.Trust.RecordedPermit

namespace RTDB.Trust.WirePermit

def authorityFrame (width : Nat) : Prop := width = 32

def positionFrame (source incarnation : Nat) (version : Option Nat) : Prop :=
  version ≠ none ∧ source = 32 ∧ incarnation = 16

/-- An identifier of full width on the wire still has to name something, and so has the stream position.
The provenance schema version and the identifier's value are separate checks. -/
theorem a_permit_is_whole {missing : Bool} {width source incarnation schema : Nat} {version : Option Nat}
    (auth : authorityFrame width)
    (position : positionFrame source incarnation version)
    (recorded : RecordedPermit.supported schema missing) :
    missing = false ∧ width = 32 ∧ source = 32 ∧ incarnation = 16 ∧ schema = 1 ∧ version ≠ none := by
  obtain ⟨sent, src, inc⟩ := position
  exact ⟨recorded.2, auth, src, inc, recorded.1, sent⟩

theorem origin_is_present (source incarnation : Nat) :
    ¬ positionFrame source incarnation none ∧
      (positionFrame source incarnation (some 0) ↔ source = 32 ∧ incarnation = 16) := by
  simp [positionFrame]

#print axioms a_permit_is_whole
#print axioms origin_is_present

end RTDB.Trust.WirePermit
