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

def imageSource (bound : Bool) (actual : Nat) (source : Nat) (replacement : Nat) : Prop :=
  bound = true ∧ actual = source ∧ replacement ≠ source

def imageBase (root : Bool) (lsn : Nat) (position : Nat) (database : Bool) (version : Bool) (time : Bool) : Prop :=
  root = true ∧ lsn = position ∧ database = true ∧ version = true ∧ time = true

def retryBirth (matching : Bool) (empty : Bool) : Prop :=
  matching = true ∧ empty = true

def suffixRecord (actual : Nat) (recorded : Nat) (prior : Int) (current : Int) : Prop :=
  actual = recorded ∧ prior ≤ current

def reachesImage (version : Bool) (time : Bool) (head : Nat) (position : Nat) : Prop :=
  version = true ∧ time = true ∧ head = position

def foldWithin (version : Nat) (time : Int) (cap : Nat) (limit : Int) : Prop :=
  version ≤ cap ∧ time ≤ limit

theorem replacement_is_distinct {bound : Bool} {actual source replacement : Nat}
    (admitted : imageSource bound actual source replacement) : replacement ≠ actual := by
  rw [admitted.2.1]
  exact admitted.2.2

theorem base_and_suffix {root database version time : Bool} {lsn position actual recorded : Nat} {prior current : Int}
    (base : imageBase root lsn position database version time) (entry : suffixRecord actual recorded prior current) :
    lsn = position ∧ actual = recorded ∧ prior ≤ current := ⟨base.2.1, entry⟩

theorem exact_replacement {matching empty version time : Bool} {head position folded cap : Nat} {stamp limit : Int}
    (birth : retryBirth matching empty) (reached : reachesImage version time head position)
    (withinCut : foldWithin folded stamp cap limit) :
    empty = true ∧ head = position ∧ folded ≤ cap ∧ stamp ≤ limit :=
  ⟨birth.2, reached.2.2, withinCut⟩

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
