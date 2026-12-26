import RTDB.Erase.Ledger

/-!
# Reviewing a settled prefix

The collector uses a retirement frontier for physical removal.
In the absence of a retirement policy it uses the settlement frontier only to skip completed reviews.
For each member outside the receipt it looks for the first pass that established the member's birth.
-/

namespace RTDB.Erase.RetirementReview

def Passed (position : Nat) (through : Option Nat) : Prop :=
  ∃ cut, through = some cut ∧ position ≤ cut

/-- A prefix bounded by the first unpaid entry cannot pass any unpaid position. -/
theorem passed_excludes_debt {owed : List Nat} {asked first settled position : Nat}
    (positive : 0 < first) (present : first ∈ owed) (earliest : ∀ p ∈ owed, first ≤ p)
    (cut : Ledger.settledPrefix asked first settled)
    (passed : Passed position (some settled)) :
    position ≤ asked ∧ position ∉ owed := by
  obtain ⟨bound, equality, below⟩ := passed
  have same := Option.some.inj equality
  subst bound
  obtain ⟨cap, excludes, _⟩ := Ledger.maximal_settled_prefix positive present earliest cut
  exact ⟨Nat.le_trans below cap, fun debt => Nat.not_lt_of_ge below (excludes position debt)⟩

def NeedsBirth (counted : Option Bool) : Prop := counted ≠ some true

def hasEvidence (clean walked : Bool) : Bool := clean || walked

def imageSource (proven : Option Nat) (position : Nat) : Nat := proven.getD position

/-- The facts of one erase about a single member of the family. -/
structure Reading where
  position : Nat
  clean : Bool
  walked : Bool

/-- The ordered walk retains the first witness for this member. -/
def firstProof : List Reading → Option Nat
  | [] => none
  | reading :: rest =>
      if hasEvidence reading.clean reading.walked then some reading.position else firstProof rest

theorem first_proof_has_evidence {readings : List Reading} {position : Nat}
    (selected : firstProof readings = some position) :
    ∃ r ∈ readings, r.position = position ∧ hasEvidence r.clean r.walked = true := by
  induction readings with
  | nil => simp [firstProof] at selected
  | cons r rest ih =>
    simp only [firstProof] at selected
    split at selected
    · rename_i proof
      exact ⟨r, List.mem_cons_self .., Option.some.inj selected, proof⟩
    · obtain ⟨other, member, same, proof⟩ := ih selected
      exact ⟨other, List.mem_cons_of_mem _ member, same, proof⟩

/-- The family gate asks every member omitted from the receipt for either a settled
disposal or a proof of birth. A live member's images must be read with a witnessing erase. -/
theorem live_member_has_a_witness {counted : Option Bool} {ended : Bool} {readings : List Reading}
    (position : Nat) (missing : counted ≠ some true) (live : ended = false)
    (answered : NeedsBirth counted → ended = true ∨ (firstProof readings).isSome = true) :
    ∃ r ∈ readings, r.position = imageSource (firstProof readings) position ∧
      (r.clean = true ∨ r.walked = true) := by
  rcases answered missing with disposed | proven
  · simp [live] at disposed
  · cases h : firstProof readings with
    | none => simp [h] at proven
    | some witness =>
      obtain ⟨r, member, same, proof⟩ := first_proof_has_evidence h
      exact ⟨r, member, same, by simpa [hasEvidence] using proof⟩

inductive Report (T : Type) where
  | waits (reason : T)
  | settled
  | silent

def report {T : Type} (held : Option T) (reviewed : Bool) : Report T :=
  match held with
  | some reason => .waits reason
  | none => if reviewed then .settled else .silent

theorem settled_iff_complete {T : Type} (held : Option T) (reviewed : Bool) :
    report held reviewed = .settled ↔ held = none ∧ reviewed = true := by
  cases held <;> cases reviewed <;> simp [report]

#print axioms passed_excludes_debt
#print axioms live_member_has_a_witness
#print axioms settled_iff_complete

end RTDB.Erase.RetirementReview
