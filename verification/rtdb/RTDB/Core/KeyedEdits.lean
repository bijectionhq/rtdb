import Std

/-! Point observations of an ordered map and its membership index.
The adapter supplies the prior value and key equality.
The independent list oracle uses unsigned keys and payloads, represented by naturals. -/

set_option autoImplicit false

namespace RTDB.Core.KeyedEdits

def value (probe key : Nat) (prior written : Option Nat) : Option Nat :=
  if probe = key then written else prior

def readRow (row : Nat × Nat) (key : Nat) : Option Nat :=
  value key row.1 none (some row.2)

def writeRow (key : Nat) (written : Option Nat) : Option (Nat × Nat) :=
  written.map (fun v => (key, v))

def survives (existing removed : Nat) : Prop := existing ≠ removed

def insertProposal (held : Option Nat) (next : Nat) : Option Nat :=
  if held = none then some next else none

def replacementAgrees (prior displaced current : Option Nat) (written : Nat) : Prop :=
  displaced = prior ∧ current = some written

def inRange (key : Nat) (lower upper : Option Nat) : Prop :=
  (∀ lo, lower = some lo → lo < key) ∧ (∀ hi, upper = some hi → key ≤ hi)

def accepts (payload : Nat) (oddOnly : Bool) : Prop :=
  oddOnly = true → payload % 2 = 1

def eligible (row : Nat × Nat) (lower upper : Option Nat) (oddOnly : Bool) : Prop :=
  inRange row.1 lower upper ∧ accepts row.2 oddOnly

def member (same prior removing : Bool) : Prop :=
  if same then removing = false else prior = true

def memberAt (probe key : Nat) (prior removing : Bool) : Prop :=
  member (decide (probe = key)) prior removing

def changes (prior removing : Bool) : Prop := prior = removing

def transition (prior removing changed current : Bool) : Prop :=
  current ≠ removing ∧ (changed = true ↔ changes prior removing)

def displacement {α : Type} (oldItem : Option α) (removing : Bool) : Prop :=
  changes oldItem.isSome removing

def firstInsertion (wasEmpty displaced : Bool) (size : Nat) (empty : Bool) : Prop :=
  wasEmpty = true ∧ displaced = false ∧ size = 1 ∧ empty = false

def repeated (duplicate present empty : Bool) : Prop :=
  duplicate = true ∧ present = true ∧ empty = false

def lastRemoval (removed present empty : Bool) : Prop :=
  removed = true ∧ present = false ∧ empty = true

/-- A write and its membership edit agree at every probe, including absent keys. -/
theorem index_tracks_write (probe key : Nat) (prior written : Option Nat) :
    (value probe key prior written).isSome = true ↔
      memberAt probe key prior.isSome written.isNone := by
  by_cases same : probe = key <;> cases written <;>
    simp [value, memberAt, member, same]

/-- A map replacement can be read back under precisely its own key. -/
theorem read_after_write (probe key : Nat) (written : Option Nat) :
    (writeRow key written).bind (fun row => readRow row probe) =
      value probe key none written := by
  cases written <;> by_cases same : probe = key <;> simp [writeRow, readRow, value, same]

/-- Editing a different key leaves a pending observation unchanged. -/
theorem other_key_unchanged (probe key : Nat) (prior written : Option Nat)
    (other : survives probe key) : value probe key prior written = prior := by
  unfold survives at other
  simp [value, other]

/-- Replaying an edit preserves the resulting membership and reports no change. -/
theorem replay (prior removing changed current : Bool)
    (step : transition prior removing changed current) :
    transition current removing false current := by
  refine ⟨step.1, ?_⟩
  simp [changes, step.1]

theorem change_iff_different (prior removing changed current : Bool)
    (step : transition prior removing changed current) :
    changed = true ↔ prior ≠ current := by
  rw [step.2]
  have h := step.1
  cases current <;> cases removing <;> cases prior <;> simp_all [changes]

theorem crossed_cuts_exclude_every_row (lo hi : Nat) (row : Nat × Nat) (oddOnly : Bool)
    (crossed : hi ≤ lo) : ¬ eligible row (some lo) (some hi) oddOnly := by
  intro hit
  exact Nat.not_lt_of_ge (Nat.le_trans (hit.1.2 hi rfl) crossed) (hit.1.1 lo rfl)

end RTDB.Core.KeyedEdits
