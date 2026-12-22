import Std

set_option autoImplicit false

/-!
# RTDB.Read.DatedFile

When a read may skip a historical file by its date.

A version covers a slice of valid time until later versions close parts of it.
What is left is a list of cells: a half-open valid slice and the system time that
closed it. A cell can be current at a valid and a system time only below both its
ends, so the date of a file bounds the lesser end of each of its cells
(`Bounds`). A read whose valid and system times are both at or after `floor`
skips the file when the date does not pass `floor`, and `never_skipped` says no
version it could show was in the file.

A merge sees some of the closing versions, not all. It then computes a later end
than the true one, which only makes the date later (`partial_history_bounds`).

A cap hides versions, so the versions that close a cell under a cap are fewer. A
date computed with the hidden ones bounds nothing (`old_date_skips_a_current_row`).
A rewrite under a cap therefore computes the date again from the versions the cap
leaves (`partial_history_bounds`, with `all` the visible closers).

`may_hold` in `rtdb-format`'s `dated_file.rs` is the test of `never_skipped`.
The date a merge writes comes from three Verus contracts, and `file_date_bounds`
is their composition. `event_step::recency` (area `temporal`) gives a date that
bounds each cell of a version: its `bounds` is `Bounds`. `row_date::of` only
raises it, and `row_date::place` gives the row to a dated file only when the
file's date passes the row's (area `compaction_step`). The calendar that picks
the file's date is not trusted. A date it puts too early refuses the merge.

The Verus and the Lean definitions are matched by reading. Premises: the cells
of a version ascend, which `ceiling_step` keeps, and `redate_capped` runs for
every capped historical file.
-/

namespace RTDB.Read.DatedFile

/-- A valid slice `[lo, hi)` of one version, current at system times below `closed`. -/
structure Cell where
  lo : Int
  hi : Int
  closed : Int

def Cell.CurrentAt (c : Cell) (valid system : Int) : Prop :=
  c.lo ≤ valid ∧ valid < c.hi ∧ system < c.closed

/-- The date passes the last coordinate at which each cell can be current. -/
def Bounds (date : Int) (cells : List Cell) : Prop :=
  ∀ c ∈ cells, min c.hi c.closed ≤ date

theorem never_skipped {date floor valid system : Int} {cells : List Cell} (bounds : Bounds date cells)
    (from_valid : floor ≤ valid) (from_system : floor ≤ system)
    {c : Cell} (member : c ∈ cells) (current : c.CurrentAt valid system) : floor < date := by
  have := bounds c member
  obtain ⟨_, before, opened⟩ := current
  omega

/-- A file whose date passes the date of a version bounds the version's cells too. -/
theorem file_date_bounds {row file : Int} {cells : List Cell} (dated : Bounds row cells) (passes : row ≤ file) :
    Bounds file cells :=
  fun c member => Int.le_trans (dated c member) passes

/-- When the closers `times` close a cell: the first of them, or `top` with none. -/
def closing (top : Int) : List Int → Int
  | [] => top
  | time :: rest => min time (closing top rest)

theorem closing_le_top (top : Int) (times : List Int) : closing top times ≤ top := by
  induction times with
  | nil => exact Int.le_refl _
  | cons time rest ih => simp only [closing]; omega

theorem closing_le {top time : Int} {times : List Int} (member : time ∈ times) : closing top times ≤ time := by
  induction times with
  | nil => cases member
  | cons first rest ih =>
    simp only [closing]
    cases member with
    | head => omega
    | tail _ later => have := ih later; omega

/-- A merge that sees fewer closers computes no earlier end. -/
theorem closing_mono {top : Int} {seen all : List Int} (known : ∀ time ∈ seen, time ∈ all) :
    closing top all ≤ closing top seen := by
  induction seen with
  | nil => exact closing_le_top top all
  | cons time rest ih =>
    have first := closing_le (top := top) (known time (List.mem_cons_self ..))
    have later := ih (fun t member => known t (List.mem_cons_of_mem _ member))
    simp only [closing]
    omega

/-- A date taken from part of a version's closers bounds the cell all of them leave. -/
theorem partial_history_bounds {top date lo hi : Int} {seen all : List Int} (known : ∀ time ∈ seen, time ∈ all)
    (dated : min hi (closing top seen) ≤ date) : Bounds date [⟨lo, hi, closing top all⟩] := by
  intro c member
  have := closing_mono (top := top) known
  cases member with
  | head => show min hi (closing top all) ≤ date; omega
  | tail _ none => cases none

/-- A merge drops only a version closed before the first system time a read may use. -/
theorem dropped_is_never_current {horizon valid system : Int} {c : Cell} (dropped : c.closed < horizon)
    (readable : horizon ≤ system) : ¬ c.CurrentAt valid system := by
  intro current
  have := current.2.2
  omega

/-- A row valid over `[0, 100)` was closed at `20` by a version a cap at `10` hides. The date `20` skips it at `50`,
where the capped history shows it. -/
theorem old_date_skips_a_current_row :
    let visible := [20].filter (fun time : Int => decide (time ≤ 10))
    (⟨0, 100, closing 1000 visible⟩ : Cell).CurrentAt 50 50 ∧ ¬ (50 : Int) < min 100 (closing 1000 [20]) := by
  simp [Cell.CurrentAt, closing] <;> omega

#print axioms never_skipped
#print axioms partial_history_bounds

end RTDB.Read.DatedFile
