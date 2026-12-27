import Std

namespace RTDB.Erase.Live

namespace Archive

/-- The queued successor holds the turn even when the act is interrupted.
Only claim advances it. The cut, generation guard and evidence remain separate. -/
def slot (turn width : Nat) := (turn % (2^64)) % width

private theorem reduceStart (a b n : Nat) : (a + b) % n = (a % n + b) % n := by
  rw [Nat.add_mod a b n, Nat.add_mod (a % n) b n, Nat.mod_mod]

private theorem reaches (turn width index : Nat) (inside : index < width) :
    ∃ offset < width, (turn + offset) % width = index := by
  have bound := Nat.mod_lt turn (show 0 < width by omega)
  by_cases ahead : turn % width ≤ index
  · refine ⟨index - turn % width, by omega, ?_⟩
    rw [reduceStart, Nat.add_sub_of_le ahead, Nat.mod_eq_of_lt inside]
  · refine ⟨width - turn % width + index, by omega, ?_⟩
    rw [reduceStart, ← Nat.add_assoc, Nat.add_sub_of_le (Nat.le_of_lt bound),
        Nat.add_mod_left, Nat.mod_eq_of_lt inside]

/-- At most one extra partial round across u64 wrap. The same calculation
applies separately to the missing members and the first ring to close. -/
theorem rotation_reaches (turn width index : Nat) (fits : width ≤ 2^64) (inside : index < width) :
    ∃ offset < 2 * width, slot (turn + offset) width = index := by
  let start := turn % (2^64)
  obtain ⟨offset, short, chosen⟩ := reaches start width index inside
  by_cases room : start + offset < 2^64
  · refine ⟨offset, by omega, ?_⟩
    unfold slot
    rw [reduceStart turn offset, Nat.mod_eq_of_lt room]
    exact chosen
  · have bound : start < 2^64 := Nat.mod_lt _ (by decide)
    refine ⟨2^64 - start + index, by omega, ?_⟩
    unfold slot
    rw [reduceStart turn _ (2^64)]
    change ((start + (2^64 - start + index)) % (2^64)) % width = index
    rw [← Nat.add_assoc, Nat.add_sub_of_le (Nat.le_of_lt bound), Nat.add_mod_left,
        Nat.mod_eq_of_lt (Nat.lt_of_lt_of_le inside fits), Nat.mod_eq_of_lt inside]

end Archive

end RTDB.Erase.Live
