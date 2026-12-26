import Std

set_option autoImplicit false

/-! The image can discharge a source erase only against one family closure.
A resolution or continuation instead belongs to its original erase. -/

namespace RTDB.Writer.ImportErase

def inherited (resolves : Nat) (continuation : Bool) : Prop :=
  continuation = true ∨ resolves ≠ 0

def search (own : Bool) (units : Nat) : Prop := own = true ∧ units ≠ 0

def sameIssuer (source issuer : Nat) : Prop := source = issuer

def samePosition (erase position : Nat) : Prop := erase = position

def identifies (source position : Bool) : Prop := source = true ∧ position = true

def complete (missing : Option Nat) : Prop := missing = none

def accept (own found : Bool) : Prop := own = false ∨ found = true

theorem independent_erase (resolves : Nat) (continuation : Bool) :
    ¬ inherited resolves continuation ↔ resolves = 0 ∧ continuation = false := by
  cases continuation <;> simp [inherited]

theorem matching_closure (source issuer erase position : Nat) (missing : Option Nat) :
    identifies (decide (source = issuer)) (decide (erase = position)) ∧
      complete missing ↔ sameIssuer source issuer ∧ samePosition erase position ∧ missing = none := by
  simp [identifies, sameIssuer, samePosition, complete, and_assoc]

theorem own_erase_needs_a_nonempty_search (units : Nat) (found : Bool)
    (searched : found = true → search true units) (accepted : accept true found) :
    units ≠ 0 ∧ found = true := by
  have hit : found = true := by simpa [accept] using accepted
  exact ⟨(searched hit).2, hit⟩

theorem inherited_erase_needs_no_search (units : Nat) :
    ¬ search false units ∧ accept false false := by
  simp [search, accept]

end RTDB.Writer.ImportErase
