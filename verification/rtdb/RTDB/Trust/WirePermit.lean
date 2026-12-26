import RTDB.Trust.RecordedPermit

namespace RTDB.Trust.WirePermit

inductive Authority where
  | configured
  | member
  | development

def proofFits (arm : Authority) (number : Int) (isLocal : Bool) : Prop :=
  match arm with
  | .development => number = 2 ∧ isLocal = true
  | .configured | .member => number = 1

def authorityFrame (arm : Authority) (number : Int) (isLocal : Bool) (width : Nat) : Prop :=
  proofFits arm number isLocal ∧ width = 32

def positionFrame (source incarnation : Nat) (version : Option Nat) : Prop :=
  version ≠ none ∧ source = 32 ∧ incarnation = 16

/-- A named account needs both a local identity on the wire and a valid recorded subject.
The provenance schema version and the stream position are separate checks. -/
theorem named_permit {number : Int} {isLocal missing blank nul : Bool}
    {width source incarnation schema : Nat} {version : Option Nat}
    (auth : authorityFrame .development number isLocal width)
    (position : positionFrame source incarnation version)
    (recorded : RecordedPermit.supported schema missing (.named blank nul)) :
    number = 2 ∧ isLocal = true ∧ missing = false ∧ blank = false ∧ nul = false ∧
      width = 32 ∧ source = 32 ∧ incarnation = 16 ∧ schema = 1 ∧ version ≠ none := by
  obtain ⟨⟨level, identity⟩, size⟩ := auth
  obtain ⟨sent, src, inc⟩ := position
  obtain ⟨nonblank, clean⟩ := RecordedPermit.a_named_account_requires_a_subject _ _ _ _ recorded
  exact ⟨level, identity, recorded.2.1, nonblank, clean, size, src, inc, recorded.1, sent⟩

theorem origin_is_present (source incarnation : Nat) :
    ¬ positionFrame source incarnation none ∧
      (positionFrame source incarnation (some 0) ↔ source = 32 ∧ incarnation = 16) := by
  simp [positionFrame]

#print axioms named_permit
#print axioms origin_is_present

end RTDB.Trust.WirePermit
