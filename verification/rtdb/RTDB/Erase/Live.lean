import Std

namespace RTDB.Erase.Live

inductive Phase where
  | armed (inventory : Nat)
  | rotated (inventory : Nat)
  | clipped (remaining : Nat)
  | complete

def rank : Phase → Nat
  | .armed inventory => inventory + 3
  | .rotated inventory => inventory + 2
  | .clipped remaining => remaining + 1
  | .complete => 0

inductive Progress : Phase → Phase → Prop
  | rotate (inventory : Nat) : Progress (.armed inventory) (.rotated inventory)
  | clip (inventory : Nat) : Progress (.rotated inventory) (.clipped inventory)
  | settle (remaining : Nat) : Progress (.clipped (remaining + 1)) (.clipped remaining)
  | receipt : Progress (.clipped 0) .complete

theorem progress_decreases_rank {before after : Phase} (step : Progress before after) :
    rank after < rank before := by
  cases step <;> simp only [rank] <;> omega

theorem armed_persists {before after : Phase} (step : Progress before after) :
    after = .complete → before = .clipped 0 := by
  cases step <;> simp

theorem progress_enabled {phase : Phase} (pending : phase ≠ .complete) :
    ∃ after, Progress phase after := by
  cases phase with
  | armed inventory => exact ⟨_, .rotate inventory⟩
  | rotated inventory => exact ⟨_, .clip inventory⟩
  | clipped remaining =>
      cases remaining with
      | zero => exact ⟨_, .receipt⟩
      | succ remaining => exact ⟨_, .settle remaining⟩
  | complete => contradiction

end RTDB.Erase.Live
