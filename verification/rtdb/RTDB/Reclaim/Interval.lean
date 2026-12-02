import RTDB.Reclaim.State

namespace RTDB.Reclaim

structure Life where
  first : Position
  retired : Option Position
  deriving DecidableEq, Repr

def Life.contains (life : Life) (c : Position) : Prop :=
  life.first ≤ c ∧ ∀ hi, life.retired = some hi → c < hi

def intervalLive (life : Life) (lo hi : Position) : Prop :=
  lo ≤ hi ∧ life.first ≤ hi ∧ ∀ hi', life.retired = some hi' → lo < hi'

theorem interval_reach_iff {life : Life} {lo hi : Position}
    (nonempty : ∀ finish, life.retired = some finish → life.first < finish) :
    intervalLive life lo hi ↔ ∃ c, lo ≤ c ∧ c ≤ hi ∧ life.contains c := by
  constructor
  · rintro ⟨ordered, first, before⟩
    by_cases startEarlier : life.first ≤ lo
    · exact ⟨lo, Nat.le_refl _, ordered, startEarlier, before⟩
    · exact ⟨life.first, Nat.le_of_lt (Nat.lt_of_not_ge startEarlier),
        first, Nat.le_refl _, nonempty⟩
  · rintro ⟨c, lo', hi', first, before⟩
    refine ⟨Nat.le_trans lo' hi', Nat.le_trans first hi', ?_⟩
    intro finish someFinish
    exact Nat.lt_of_le_of_lt lo' (before finish someFinish)

theorem uncovered_beside_partitions {first last coveredFirst coveredLast point : Nat}
    (covered : coveredFirst ≤ coveredLast) (beforeEnd : coveredFirst ≤ last)
    (afterStart : first ≤ coveredLast) :
    let gap := first < coveredFirst ∧ first ≤ point ∧ point ≤ coveredFirst - 1
    let suffix := coveredLast < last ∧ coveredLast + 1 ≤ point ∧ point ≤ last
    ((first ≤ point ∧ point ≤ last ∧ (point < coveredFirst ∨ coveredLast < point)) ↔
      gap ∨ suffix) ∧ ¬ (gap ∧ suffix) := by
  dsimp
  constructor <;> omega

theorem garbage_as_of_exact {time : Position → Int} {retired lo : Position}
    (strict : ∀ a b, a < b → time a < time b) :
    retired ≤ lo ↔ time retired ≤ time lo := by
  constructor
  · intro order
    rcases Nat.lt_or_eq_of_le order with lt | eq
    · exact Int.le_of_lt (strict _ _ lt)
    · simp [eq]
  · intro order
    apply Classical.byContradiction
    intro opposite
    exact (Int.not_lt_of_ge order) (strict lo retired (Nat.lt_of_not_ge opposite))

end RTDB.Reclaim
