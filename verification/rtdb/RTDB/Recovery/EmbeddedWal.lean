import Std

namespace RTDB.Recovery.EmbeddedWal

/-- A WAL may start inside a checkpointed prefix or at the first new decision.
Every later frame must be contiguous, including frames skipped during recovery. -/
def follows (previous : Option Nat) (number checkpoint : Nat) : Prop :=
  match previous with
  | none => number ≠ 0 ∧ number ≤ checkpoint + 1
  | some prior => number = prior + 1

def covered (number checkpoint : Nat) : Prop := number ≤ checkpoint

def head (previous : Option Nat) (checkpoint : Nat) : Nat :=
  max checkpoint (previous.getD 0)

theorem advance {previous : Option Nat} {number checkpoint : Nat}
    (valid : follows previous number checkpoint) :
    head (some number) checkpoint =
      head previous checkpoint + (if number ≤ checkpoint then 0 else 1) := by
  cases previous <;> simp [follows, head] at * <;> split <;> omega

theorem covered_keeps_head {previous : Option Nat} {number checkpoint : Nat}
    (valid : follows previous number checkpoint) (skip : covered number checkpoint) :
    head (some number) checkpoint = head previous checkpoint := by
  unfold covered at skip
  rw [advance valid, if_pos skip, Nat.add_zero]

inductive Scan (checkpoint : Nat) : Option Nat → List Nat → Option Nat → Prop where
  | empty {previous} : Scan checkpoint previous [] previous
  | step {previous number rest last} :
      follows previous number checkpoint →
      Scan checkpoint (some number) rest last →
      Scan checkpoint previous (number :: rest) last

/-- A covered prefix contributes nothing and every live decision advances the
sequence once, even when it leaves the native database position unchanged. -/
theorem replay_count {checkpoint : Nat} {previous last : Option Nat} {frames : List Nat}
    (scan : Scan checkpoint previous frames last) :
    head last checkpoint =
      head previous checkpoint + (frames.filter fun n => decide (checkpoint < n)).length := by
  induction scan with
  | empty => simp
  | @step previous number rest last valid _ ih =>
    rw [ih, advance valid]
    by_cases h : checkpoint < number
    · simp [h, Nat.not_le.mpr h] <;> omega
    · simp [h, Nat.le_of_not_gt h]

end RTDB.Recovery.EmbeddedWal
