import RTDB.Read.VisibleWindow

set_option autoImplicit false

/-!
# RTDB.Read.BelievedRead

What a write of a row needs of the row's history (`ReadKey::Believed`, `Reader::believed_histories`).

A decision about a write asks what the row shows over a window of valid time. The read gathers the newest versions until one of them,
`e`, completes the window, and it leaves every file whose last position is older than `e`. `file_may_add` decides that for each
file, and a file that names no position is opened. So the read costs what the decision needs, and not what the history holds.

Two kinds of version never reach the list of the law. A version that a restore undid lies above the cut of the restore: its file is
read under the cap, which hides the version before it is judged, and a merge applies the cap (`fork_cap::an_undone_row_is_left_out`).
So `newer`, `e` and `older` are versions of the line that stands. A version that an erase of the row took away took every older one
with it, so it counts as the erase itself, which defines every instant and settles the window.

The law holds for any choice that leaves out only versions older than `e`: the stop inside one source, a page left by its
newest time and a file left by its last position.
-/

namespace RTDB.Read.BelievedRead

open RTDB.Read.VisibleWindow

variable {V : Type}

/-- Whether a read settled at `settled` opens a file that names `last` as its last position. -/
def opens (settled : Nat) : Option Nat → Bool
  | none => true
  | some last => decide (settled ≤ last)

/-- What a history shows is one of its versions. -/
theorem shown_is_held (t : Int) (v : Version V) : ∀ h : List (Version V), show_ h t = some v → v ∈ h
  | [], shown => by simp [show_] at shown
  | e :: rest, shown => by
    by_cases d : e.defines t
    · simp [show_, d] at shown
      simp [shown]
    · simp [show_, d] at shown
      exact List.mem_cons_of_mem _ (shown_is_held t v rest shown)

/-- A read that leaves out only versions older than the one that settles the window shows what the whole history shows. -/
theorem a_read_may_leave_older_versions (lo hi : Int) (newer older : List (Version V)) (e : Version V)
    (keep : Version V → Bool) (covers : Covers lo hi (newer ++ [e])) (order : ∀ v ∈ newer, e.at_ ≤ v.at_)
    (left : ∀ v, keep v = false → v.at_ < e.at_) :
    within lo hi (show_ (((newer ++ [e]) ++ older).filter keep)) = within lo hi (show_ ((newer ++ [e]) ++ older)) := by
  funext t
  simp only [within]
  split
  · rename_i inside
    apply show_filter
    intro v shown
    obtain ⟨w, found⟩ := Option.isSome_iff_exists.mp (covers t inside.1 inside.2)
    have same : w = v := by
      rw [show_append] at shown
      simpa [overlay, found] using shown
    have held : w ∈ newer ++ [e] := shown_is_held t w _ found
    have recent : e.at_ ≤ w.at_ := by
      rcases List.mem_append.mp held with among | last
      · exact order w among
      · exact Nat.le_of_eq (congrArg Version.at_ (List.mem_singleton.mp last).symm)
    rw [← same]
    cases kept : keep w with
    | true => rfl
    | false => exact absurd (left w kept) (Nat.not_lt.mpr recent)
  · rfl

/-- Files whose named positions bound their versions may stay closed below the settling version. -/
theorem a_read_may_leave_older_files (lo hi : Int) (newer older : List (Version V)) (e : Version V)
    (last : Version V → Option Nat) (covers : Covers lo hi (newer ++ [e])) (order : ∀ v ∈ newer, e.at_ ≤ v.at_)
    (honest : ∀ v named, last v = some named → v.at_ ≤ named) :
    within lo hi (show_ (((newer ++ [e]) ++ older).filter (fun v => opens e.at_ (last v)))) =
      within lo hi (show_ ((newer ++ [e]) ++ older)) := by
  apply a_read_may_leave_older_versions lo hi newer older e _ covers order
  intro v shut
  have closed : opens e.at_ (last v) = false := shut
  cases names : last v with
  | none => simp [opens, names] at closed
  | some named =>
    simp [opens, names] at closed
    exact Nat.lt_of_le_of_lt (honest v named names) closed

/-- So whatever a write decides from the row, it decides the same from the reduced read. -/
theorem a_decision_needs_no_older_file {D : Type} (decision : View V → D) (lo hi : Int) (newer older : List (Version V))
    (e : Version V) (last : Version V → Option Nat) (covers : Covers lo hi (newer ++ [e]))
    (order : ∀ v ∈ newer, e.at_ ≤ v.at_) (honest : ∀ v named, last v = some named → v.at_ ≤ named) :
    decision (within lo hi (show_ (((newer ++ [e]) ++ older).filter (fun v => opens e.at_ (last v))))) =
      decision (within lo hi (show_ ((newer ++ [e]) ++ older))) :=
  congrArg decision (a_read_may_leave_older_files lo hi newer older e last covers order honest)

/-- A write inside the window changes what the row shows only at instants that the read settled. So it ends and shortens versions
that were read, and leaves every other version as it stood. -/
theorem a_write_changes_only_what_was_read (lo hi : Int) (newer older : List (Version V)) (e w : Version V)
    (covers : Covers lo hi (newer ++ [e])) (inside : ∀ t, w.defines t → lo ≤ t ∧ t < hi) (t : Int)
    (changed : show_ (w :: ((newer ++ [e]) ++ older)) t ≠ show_ ((newer ++ [e]) ++ older) t) :
    show_ ((newer ++ [e]) ++ older) t = show_ (newer ++ [e]) t := by
  by_cases d : w.defines t
  · obtain ⟨v, found⟩ := Option.isSome_iff_exists.mp (covers t (inside t d).1 (inside t d).2)
    rw [show_append]
    simp [overlay, found]
  · exact absurd (by simp [show_, d]) changed

/-- A window that begins after the write misses a version that the write ends. -/
theorem a_window_past_the_write_misses_what_it_ends :
    let old : Version Nat := ⟨0, 10, false, 1, 7⟩
    let new : Version Nat := ⟨5, 10, false, 2, 8⟩
    (show_ [new] 3).map Version.value = none ∧ (show_ [new, old] 3).map Version.value = some 7 :=
  ⟨rfl, rfl⟩

/-- A file that names too low a position hides the newest version, so such a file must name none. -/
theorem a_wrong_position_hides_the_newest :
    let old : Version Nat := ⟨0, 10, false, 1, 7⟩
    let new : Version Nat := ⟨0, 10, false, 2, 8⟩
    let wrong := fun v : Version Nat => if v.at_ = 2 then some 0 else some 1
    (show_ ([new, old].filter (fun v => opens 1 (wrong v))) 5).map Version.value = some 7 ∧
      (show_ [new, old] 5).map Version.value = some 8 :=
  ⟨rfl, rfl⟩

end RTDB.Read.BelievedRead
