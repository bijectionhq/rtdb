import RTDB.Read.Ack

/-! The writer can answer a hot read from its published head.
The positions compared here are log positions on the segment named by the cut.
The reader still confirms the family masks and asks again on the same live generation. -/

namespace RTDB.Writer.ConfirmedPrefix

def capture (head : Nat) (owed : Bool) : Option Nat :=
  if owed then none else some head

def doubted (fenced unknown nowFenced nowUnknown : Bool) : Bool :=
  (fenced || unknown) || (nowFenced || nowUnknown)

def stands (owns suspect live : Bool) : Prop :=
  owns = true ∧ suspect = false ∧ live = true

def covers (through target masking : Nat) : Prop :=
  max target masking ≤ through

/-- Every record required by the read, including any later masking record, lies in the captured head.
Both stands must be clear even when one has replaced the other. -/
theorem answered_capture {head through target masking : Nat}
    {owed owns fenced unknown nowFenced nowUnknown live : Bool}
    (taken : capture head owed = some through)
    (current : stands owns (doubted fenced unknown nowFenced nowUnknown) live)
    (covered : covers through target masking) :
    owed = false ∧ through = head ∧ owns = true ∧ live = true ∧
      fenced = false ∧ unknown = false ∧ nowFenced = false ∧ nowUnknown = false ∧
      ∀ record, record ≤ target ∨ record ≤ masking → record ≤ head := by
  have cleared : owed = false ∧ through = head := by
    cases owed <;> simp [capture] at taken
    exact ⟨rfl, taken.symm⟩
  obtain ⟨owner, clear, active⟩ := current
  simp only [doubted, Bool.or_eq_false_iff] at clear
  unfold covers at covered
  refine ⟨cleared.1, cleared.2, owner, active, clear.1.1, clear.1.2, clear.2.1, clear.2.2, ?_⟩
  intro record required
  rw [← cleared.2]
  exact Nat.le_trans (required.elim (fun h => Nat.le_trans h (Nat.le_max_left target masking))
    (fun h => Nat.le_trans h (Nat.le_max_right target masking))) covered

/-- An acknowledged record at or before the fresh target cannot be missing from an answering prefix. -/
theorem acknowledged_record {record durable applied target masking through : Nat} {readback : Bool}
    (ack : Read.Ack.mayAcknowledge record durable applied readback = true)
    (requested : durable ≤ target) (covered : covers through target masking) :
    record ≤ through := by
  have held := ((Read.Ack.ack_gate record durable applied readback).mp ack).2.1
  unfold covers at covered
  exact Nat.le_trans (Nat.le_trans held requested) (Nat.le_trans (Nat.le_max_left target masking) covered)

end RTDB.Writer.ConfirmedPrefix
