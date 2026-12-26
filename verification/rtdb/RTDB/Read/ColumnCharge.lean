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

/-- A copy pays for a page of overhead, eight field copies and a 64-byte slot for each row. -/
def copyDescriptors (field rows : Nat) : Nat := 4096 + 8 * field + 64 * rows

def estimatedBytes (prior estimate : Nat) : Nat := estimate + prior

theorem all_estimates (estimates : List Nat) (prior : Nat) :
    estimates.foldl estimatedBytes prior = prior + estimates.sum := by
  induction estimates generalizing prior with
  | nil => simp
  | cons head tail ih =>
    rw [List.foldl_cons, ih, List.sum_cons]
    unfold estimatedBytes
    omega

theorem copy_funds_each_slot {field rows row : Nat} (inside : row < rows) :
    within 0 (copyDescriptors field rows) (4096 + 8 * field + 64 * row) 64 := by
  intro offset bound
  unfold copyDescriptors
  omega

/-- A join grows to at least sixteen slots or twice the old space, capped by its row limit. -/
def joinCapacity (capacity limit : Nat) : Nat := min limit (max 16 (2 * capacity))

theorem next_join_row {capacity limit : Nat} (room : capacity < limit) :
    capacity + 1 ≤ joinCapacity capacity limit ∧ joinCapacity capacity limit ≤ limit := by
  simp only [joinCapacity, Nat.min_def, Nat.max_def]
  (repeat' split) <;> omega

/-- A nonempty span may borrow only from an array of the declared scalar type. -/
def lendable (stop length : Nat) (same scalar bottom : Bool) : Prop :=
  stop ≤ length ∧ same = true ∧ scalar = true ∧ bottom = false

theorem borrowed_row_exists {start row stop length : Nat} {same scalar bottom : Bool}
    (lend : lendable stop length same scalar bottom) (inside : start ≤ row ∧ row < stop) :
    row < length ∧ bottom = false :=
  ⟨Nat.lt_of_lt_of_le inside.2 lend.1, lend.2.2.2⟩

def lentMetadata (held descriptor logical : Nat) : Nat := held + (descriptor + logical)

theorem metadata_covers_both (held descriptor logical : Nat) :
    within 0 (lentMetadata held descriptor logical) held descriptor ∧
      within 0 (lentMetadata held descriptor logical) (held + descriptor) logical := by
  unfold within lentMetadata
  constructor <;> intro offset bound <;> omega

/-- The first row exists independently of the number of columns. -/
def firstArgument (rows : Nat) : Prop := 1 ≤ rows

/-- Every argument in the first row needs a full output slot. -/
def argumentSlots (count width : Nat) : Nat := width * count

def metadataCost (held key value : Nat) : Nat := held + 128 + 8 * key + 8 * value

def fieldCost (held size : Nat) : Nat := 2048 + held + 8 * size

theorem metadata_and_field_commute (held key value size : Nat) :
    fieldCost (metadataCost held key value) size = metadataCost (fieldCost held size) key value := by
  unfold fieldCost metadataCost
  omega

def emptySlots (capacity used : Nat) : Nat := capacity - used

def typeStorage (spare width : Nat) : Nat := 256 + width * spare

theorem type_slots_charged_once {capacity used : Nat} (fits : used ≤ capacity) (width : Nat) :
    typeStorage (emptySlots capacity used) width + argumentSlots used width =
      256 + argumentSlots capacity width := by
  unfold typeStorage emptySlots argumentSlots
  rw [Nat.add_assoc, ← Nat.mul_add, Nat.sub_add_cancel fits]

theorem first_row_slot_covered {rows count width i : Nat} (present : firstArgument rows) (inside : i < count) :
    0 < rows ∧ within 0 (argumentSlots count width) (width * i) width := by
  refine ⟨present, ?_⟩
  intro offset bound
  have fits := Nat.mul_le_mul_left width (Nat.succ_le_of_lt inside)
  rw [Nat.mul_succ] at fits
  unfold argumentSlots
  omega

/-- Each retained page owns a source slot and a copy of the logical type. -/
def listSpans (pages slot logical spans : Nat) : Nat :=
  spans + (pages * slot + pages * logical + 1024)

theorem list_sources_after_split (pages slot logical spans : Nat) :
    listSpans pages slot logical spans - spans = pages * slot + pages * logical + 1024 := by
  simp [listSpans]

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

/-- A source pays for its own allocation, even if a built column borrows only a slice. -/
def contribution (capacity : Nat) (lent : Bool) : Nat :=
  if lent = false then capacity else 0

theorem contributes_iff (capacity : Nat) (lent : Bool) :
    0 < contribution capacity lent ↔ owes capacity lent := by
  constructor
  · intro positive
    cases lent with
    | false => exact ⟨0, positive, rfl⟩
    | true => simp [contribution] at positive
  · rintro ⟨i, inside, rfl⟩
    exact Nat.lt_of_le_of_lt (Nat.zero_le i) inside

/-- The array's descriptor bytes remain after subtracting the reported buffer size.
Only distinct newly owned allocations are added back. -/
def builtTotal (prior array buffers allocated : Nat) : Nat :=
  prior + allocated + (array - buffers)

theorem borrowed_slice_cost (prior array buffers allocated capacity : Nat) :
    builtTotal prior array buffers (allocated + contribution capacity false) =
      builtTotal prior array buffers (allocated + contribution capacity true) + capacity := by
  simp [builtTotal, contribution]
  omega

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

/-- Each selected column needs one position, and each row needs a page and a row number. -/
def gatherScratch (rows width pick position : Nat) : Nat :=
  width * position + rows * pick

theorem gather_after_picks (rows width pick position : Nat) :
    gatherScratch rows width pick position - rows * pick = width * position := by
  simp [gatherScratch]

/-- The least increment taking a vector's length to at least the requested run count. -/
def runDeficit (current target : Nat) : Nat := target - current

theorem run_deficit_minimal (current target ask : Nat) :
    runDeficit current target ≤ ask ↔ target ≤ current + ask := by
  unfold runDeficit
  omega

/-- A source advances with the place in the run.
Merged null spans share a slot and always read its placeholder row. -/
def spanRow (source : Option Nat) (place : Nat) : Nat :=
  (source.map (· + place)).getD 0

theorem span_row_in_source {first count place : Nat} (inside : place < count) :
    first ≤ spanRow (some first) place ∧ spanRow (some first) place < first + count := by
  change first ≤ first + place ∧ first + place < first + count
  omega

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
