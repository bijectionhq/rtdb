import Std

set_option autoImplicit false

namespace RTDB.Reclaim.LossRecord

/-- Two names use the same coordinate, either durable positions or end versions. -/
def sameName (checked stored : Nat × Nat × Nat) : Prop :=
  checked.1 = stored.1 ∧ checked.2.1 = stored.2.1 ∧ checked.2.2 = stored.2.2

def corroborates (sealed nothingAbove : Bool) (stored : Nat) (requested : Option Nat) : Prop :=
  sealed = nothingAbove ∧ ∀ v, requested = some v → v = stored

theorem opening_agrees (db successor position : Nat) (stored : Nat × Nat × Nat)
    (sealed nothingAbove : Bool) (version requested : Nat) :
    sameName (db, successor, position) stored ∧ corroborates sealed nothingAbove version (some requested) ↔
      stored = (db, successor, position) ∧ sealed = nothingAbove ∧ version = requested := by
  rcases stored with ⟨d, s, p⟩
  simp [sameName, corroborates, and_assoc, eq_comm]

theorem a_missing_seal_refuses (version : Nat) (requested : Option Nat) :
    ¬ corroborates false true version requested := by
  simp [corroborates]

theorem an_opening_implies_a_read (sealed nothingAbove : Bool) (version requested : Nat)
    (ok : corroborates sealed nothingAbove version (some requested)) :
    corroborates sealed nothingAbove version none := by
  simp [corroborates, ok.1]

/-- A sealed deadline can advance only on the same log. -/
def Ready (bound fresh : Nat × Int) : Prop :=
  bound.1 = fresh.1 ∧ bound.2 ≤ fresh.2

theorem publication_covers_both_lease_reads (pos : Nat) (prepared late : Int) (fresh : Nat × Int)
    (accepted : Ready (pos, max prepared late) fresh) :
    fresh.1 = pos ∧ prepared ≤ fresh.2 ∧ late ≤ fresh.2 := by
  exact ⟨accepted.1.symm, Int.max_le.mp accepted.2⟩

end RTDB.Reclaim.LossRecord
