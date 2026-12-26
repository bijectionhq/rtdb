import Std

set_option autoImplicit false

/-! The writer pages the ledgers of an ended generation before taking its end row.
A full page leaves the ledger open for another read, even when none of the keys was live. -/

namespace RTDB.Writer.BoundWalk

def mustRead (resident flushed : Bool) : Prop := resident = true ∨ flushed = true

theorem skip_only_if_absent (resident flushed : Bool) :
    ¬ mustRead resident flushed ↔ resident = false ∧ flushed = false := by
  cases resident <;> cases flushed <;> simp [mustRead]

def allowed (armed writer : Bool) : Prop := armed = true ∧ writer = true

theorem follower_cannot_walk (armed : Bool) : ¬ allowed armed false := by
  simp [allowed]

def room (read limit : Nat) : Prop := read + 1 < limit
def complete (visited ledgers : Nat) : Prop := visited = ledgers

variable {K : Type}

def cursor (last : Option K) (rows requested : Nat) : Option K :=
  if requested = rows then last else none

def advance (visited : Nat) (next : Option K) : Nat :=
  match next with
  | some _ => visited
  | none => visited + 1

theorem end_row_has_space {read limit wanted rows : Nat} (space : room read limit)
    (request : read + wanted + 1 = limit) (within : rows ≤ wanted) :
    0 < wanted ∧ read + rows + 1 ≤ limit := by
  unfold room at space
  omega

theorem remove_only_after_last_short_page {visited ledgers rows requested : Nat}
    (pending : visited < ledgers) (within : rows ≤ requested) (last : K) :
    complete (advance visited (cursor (some last) rows requested)) ledgers ↔
      visited + 1 = ledgers ∧ rows < requested := by
  by_cases full : requested = rows <;> simp [cursor, advance, complete, full] <;> omega

theorem empty_last_page (visited : Nat) (requested : Nat) :
    complete (advance visited (cursor (none : Option K) 0 requested)) (visited + 1) := by
  simp [cursor, advance, complete]

end RTDB.Writer.BoundWalk
