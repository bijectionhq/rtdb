import Std

/-!
The writer forecasts the room a group may fill and how far to advance its next cut.
Catalog admission still accounts for the bytes actually retained by the group.
-/

namespace RTDB.Writer.Flow

def recordsDuration (finished success : Bool) : Bool := finished && success

theorem failed_cut_keeps_estimate (finished : Bool) :
    recordsDuration finished false = false := by
  simp [recordsDuration]

#print axioms failed_cut_keeps_estimate

def margin (budget each : Nat) : Nat := max (budget / 8) (min each (budget / 4))

def free (budget used each : Nat) : Nat := budget - margin budget each - used

def bootstrap (room : Nat) : Nat :=
  if room = 0 then 0 else min 32 (max 1 (room / 65536))

def window (room each slots : Nat) : Nat :=
  min slots (if each = 0 then bootstrap room else room / each)

def threshold (normal incoming : Nat) : Nat := normal - min (normal / 2) (incoming - normal)

theorem measured_group_preserves_margin {budget used each slots : Nat} (measured : 0 < each)
    (fits : used + margin budget each ≤ budget) :
    let count := window (free budget used each) each slots
    count ≤ slots ∧ used + count * each + margin budget each ≤ budget := by
  let room := free budget used each
  have within : window room each slots ≤ room / each := by
    simp only [window, ite_eq_right (Nat.ne_of_gt measured)]
    exact Nat.min_le_right _ _
  have bound := Nat.le_trans (Nat.mul_le_mul_right each within) (Nat.div_mul_le_self room each)
  change window room each slots ≤ slots ∧ used + window room each slots * each + margin budget each ≤ budget
  constructor
  · unfold window
    exact Nat.min_le_left _ _
  have total : used + room + margin budget each = budget := by
    dsimp [room, free]
    omega
  omega

theorem no_room_no_group (budget used each slots : Nat)
    (full : budget ≤ used + margin budget each) :
    window (free budget used each) each slots = 0 := by
  have empty : free budget used each = 0 := by
    unfold free
    omega
  simp [window, empty, bootstrap]

theorem bootstrap_makes_progress {room slots : Nat} (space : 0 < room) (ready : 0 < slots) :
    0 < window room 0 slots ∧ window room 0 slots ≤ 32 := by
  rw [window, ite_eq_left rfl, bootstrap, ite_eq_right (Nat.ne_of_gt space)]
  omega

theorem more_arrivals_advance_the_cut {normal before after : Nat} (growth : before ≤ after) :
    normal ≤ 2 * threshold normal after ∧ threshold normal after ≤ threshold normal before := by
  unfold threshold
  omega

#print axioms measured_group_preserves_margin
#print axioms no_room_no_group
#print axioms bootstrap_makes_progress
#print axioms more_arrivals_advance_the_cut

end RTDB.Writer.Flow
