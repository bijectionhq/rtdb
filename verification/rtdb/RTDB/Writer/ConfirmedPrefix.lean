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

def covers (through target : Nat) : Prop :=
  target ≤ through

def pending (decided applied : Nat) : Prop :=
  applied < decided

def releaseAfterMasks (answersNow closed : Bool) : Prop :=
  answersNow = true ∧ closed = false

/-- A pending decision may justify waiting for a later prefix.
It cannot release the current one below the requested log position. -/
theorem waiting_cannot_release {decided applied through target : Nat} {closed : Bool}
    (waiting : pending decided applied ∧ ¬ covers through target) :
    applied < decided ∧ ¬ releaseAfterMasks (decide (target ≤ through)) closed := by
  have short : ¬ target ≤ through := waiting.2
  exact ⟨waiting.1, fun released => short (of_decide_eq_true released.1)⟩

/-- A shutdown observed after the masks were read cancels even a current answer. -/
theorem shutdown_blocks_release (answersNow : Bool) :
    ¬ releaseAfterMasks answersNow true := by
  simp [releaseAfterMasks]

/-- Every record that the read must see lies in the captured head. An erase that the cut must respect is a masking
record at or below the target, so it is one of them.
Both stands must be clear even when one has replaced the other. -/
theorem answered_capture {head through target : Nat}
    {owed owns fenced unknown nowFenced nowUnknown live : Bool}
    (taken : capture head owed = some through)
    (current : stands owns (doubted fenced unknown nowFenced nowUnknown) live)
    (covered : covers through target) :
    owed = false ∧ through = head ∧ owns = true ∧ live = true ∧
      fenced = false ∧ unknown = false ∧ nowFenced = false ∧ nowUnknown = false ∧
      ∀ record, record ≤ target → record ≤ head := by
  have cleared : owed = false ∧ through = head := by
    cases owed <;> simp [capture] at taken
    exact ⟨rfl, taken.symm⟩
  obtain ⟨owner, clear, active⟩ := current
  simp only [doubted, Bool.or_eq_false_iff] at clear
  unfold covers at covered
  refine ⟨cleared.1, cleared.2, owner, active, clear.1.1, clear.1.2, clear.2.1, clear.2.2, ?_⟩
  intro record required
  rw [← cleared.2]
  exact Nat.le_trans required covered

/-- An acknowledged record at or before the fresh target cannot be missing from an answering prefix. -/
theorem acknowledged_record {record durable applied target through : Nat} {readback : Bool}
    (ack : Read.Ack.mayAcknowledge record durable applied readback = true)
    (requested : durable ≤ target) (covered : covers through target) :
    record ≤ through := by
  have held := ((Read.Ack.ack_gate record durable applied readback).mp ack).2.1
  unfold covers at covered
  exact Nat.le_trans (Nat.le_trans held requested) covered

end RTDB.Writer.ConfirmedPrefix
