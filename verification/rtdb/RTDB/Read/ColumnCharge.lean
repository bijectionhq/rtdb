import Std

/-! Buffer coverage and the charge for a built column that can borrow from its sources. -/

namespace RTDB.Read.ColumnCharge

/-- Both boundaries of a view count, including the sole boundary of an empty view.
Offsets use the same backing allocation. -/
def within (base size start width : Nat) : Prop :=
  ∀ offset ≤ width, base ≤ start + offset ∧ start + offset ≤ base + size

/-- A reservation pays for every byte of the array. -/
def funded (bytes reserved : Nat) : Prop :=
  ∀ index < bytes, index < reserved

/-- Packed components, optional dense tags and offsets, row storage, field copies and scratch. -/
def packedFloats (count rows field : Nat) (dense : Bool) : Nat :=
  16 * count + (if dense then count + 4 * count else 0) + 8 * rows + 4 * field + 8192

theorem packed_boundary_funded {count rows field i : Nat} {dense : Bool} (inside : i ≤ rows) :
    within 0 (packedFloats count rows field dense) (4 * i) 4 := by
  intro j hj
  unfold packedFloats
  omega

theorem dense_surcharge (count rows field : Nat) :
    packedFloats count rows field true = packedFloats count rows field false + 5 * count := by
  simp [packedFloats]
  omega

/-- A buffer contributes a new charge if some byte of its backing is outside the source set.
The caller tests source membership at allocation granularity. -/
def owes (capacity : Nat) (lent : Bool) : Prop :=
  ∃ index < capacity, lent = false

/-- A retained view is too expensive when some pinned byte lies outside the allowance
of two copies of the visible data and a page of overhead. -/
def excessBacking (visible backing : Nat) : Prop :=
  ∃ index < backing, visible + visible + 4096 ≤ index

theorem retaining_fits_iff (visible backing : Nat) :
    ¬ excessBacking visible backing ↔ funded backing (visible + visible + 4096) := by
  constructor
  · intro retained index inside
    exact Nat.lt_of_not_ge (fun outside => retained ⟨index, inside, outside⟩)
  · rintro paid ⟨index, inside, outside⟩
    exact (Nat.not_lt_of_ge outside) (paid index inside)

/-- Each source needs a slot and each maximal run of null spans needs one slot. -/
def needsSlot (afterNull isNull : Bool) : Prop :=
  isNull = false ∨ (isNull = true ∧ afterNull = false)

theorem only_null_neighbors_share (afterNull isNull : Bool) :
    ¬ needsSlot afterNull isNull ↔ afterNull = true ∧ isNull = true := by
  cases afterNull <;> cases isNull <;> simp [needsSlot]

theorem nested_view {base size middle width start count : Nat}
    (outer : within base size middle width) (inner : within middle width start count) :
    within base size start count := by
  intro i hi
  have left := outer 0 (Nat.zero_le width)
  have right := outer width (Nat.le_refl width)
  have point := inner i hi
  omega

theorem view_funded {bytes reserved start width : Nat}
    (paid : funded bytes reserved) (view : within 0 bytes start width) :
    ∀ index < width, start + index < reserved := by
  intro i hi
  have last := view width (Nat.le_refl width)
  exact paid (start + i) (by omega)

theorem one_payer {capacity : Nat} (positive : 0 < capacity) (lent : Bool) :
    owes capacity lent ↔ lent = false :=
  ⟨fun ⟨_, _, h⟩ => h, fun h => ⟨0, positive, h⟩⟩

end RTDB.Read.ColumnCharge
