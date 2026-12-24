import Std

set_option autoImplicit false

/-!
# RTDB.Read.CensusFence

Why a writer reads the census fence once, when it opens.

A census of a parked database makes its fence durable and only then looks at the
head again. It answers if it finds the parked version that it read. A writer moves
the head, which only grows, and only then reads the fence. So whoever answers has
written before that writer reads (`every_promise_is_read`), and no batch of the
tenure lies below the promise (`no_batch_below_a_promise`). A writer that reads
before it moves the head can miss the promise (`a_read_before_the_move_misses`),
and so can the writer after a census that looks before it writes
(`a_look_before_the_write_misses`).

Instants are the steps of the store of the head and of the fence. `reads` is what
the fence register gives: a read that begins after a write ended returns it or a
later value, since the register is only ever raised.
-/

namespace RTDB.Read.CensusFence

/-- The move is after the look, since the look found a version below the one that the move made. -/
theorem parked_when_seen_moves_later (head : Nat → Nat) (seen moved parked : Nat)
    (grows : ∀ a b, a ≤ b → head a ≤ head b) (found : head seen = parked) (moves : parked < head moved) :
    seen < moved := by
  rcases Nat.lt_or_ge seen moved with after | before
  · exact after
  · have := grows moved seen before
    omega

theorem every_promise_is_read (head : Nat → Nat) (written seen moved read parked promised fence : Nat)
    (grows : ∀ a b, a ≤ b → head a ≤ head b) (found : head seen = parked) (moves : parked < head moved)
    (durable_first : written < seen) (moved_first : moved < read)
    (reads : written < read → promised ≤ fence) : promised ≤ fence := by
  have later := parked_when_seen_moves_later head seen moved parked grows found moves
  exact reads (by omega)

/-- Every batch of the tenure starts at the fence that its writer read. -/
theorem no_batch_below_a_promise (head : Nat → Nat) (written seen moved read parked promised fence moment : Nat)
    (grows : ∀ a b, a ≤ b → head a ≤ head b) (found : head seen = parked) (moves : parked < head moved)
    (durable_first : written < seen) (moved_first : moved < read)
    (reads : written < read → promised ≤ fence) (granted : fence ≤ moment) : promised ≤ moment :=
  Nat.le_trans (every_promise_is_read head written seen moved read parked promised fence grows found moves
    durable_first moved_first reads) granted

theorem a_read_before_the_move_misses :
    ∃ written seen moved read promised fence : Nat, written < seen ∧ seen < moved ∧ read < moved ∧
      (written < read → promised ≤ fence) ∧ ¬ promised ≤ fence :=
  ⟨1, 2, 3, 0, 5, 0, by omega, by omega, by omega, by omega, by omega⟩

theorem a_look_before_the_write_misses :
    ∃ written seen moved read promised fence : Nat, seen < written ∧ seen < moved ∧ moved < read ∧
      (written < read → promised ≤ fence) ∧ ¬ promised ≤ fence :=
  ⟨3, 0, 1, 2, 5, 0, by omega, by omega, by omega, by omega, by omega⟩

end RTDB.Read.CensusFence
