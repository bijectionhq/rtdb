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

/-- The versions of a history at or below a position, which is what stood there. -/
def upTo (basis : Nat) (h : List (Version V)) : List (Version V) := h.filter (fun v => decide (v.at_ ≤ basis))

theorem upTo_filter (basis : Nat) (keep : Version V → Bool) (h : List (Version V)) :
    upTo basis (h.filter keep) = (upTo basis h).filter keep := by
  simp only [upTo, List.filter_filter]
  exact congrArg (fun judge => h.filter judge) (funext fun _ => Bool.and_comm _ _)

/-- Where some versions of a history show something, the whole history does. -/
theorem shown_beside (t : Int) (keep : Version V → Bool) :
    ∀ h : List (Version V), (show_ (h.filter keep) t).isSome → (show_ h t).isSome
  | [], shown => shown
  | e :: rest, shown => by
    by_cases d : e.defines t
    · simp [show_, d]
    · have below : (show_ (rest.filter keep) t).isSome := by
        cases kept : keep e with
        | true =>
          rw [List.filter_cons_of_pos kept] at shown
          simpa [show_, d] using shown
        | false =>
          rw [List.filter_cons_of_neg (by simp [kept])] at shown
          exact shown
      simpa [show_, d] using shown_beside t keep rest below

/-- A read since a basis goes on until versions at or below the basis settle the window, the last of them `e`, and leaves out
only versions older than `e`. It shows what the whole history shows at the head, and what it showed at the basis. -/
theorem a_read_since_a_basis_shows_both_ends (basis : Nat) (lo hi : Int) (newer older : List (Version V)) (e : Version V)
    (keep : Version V → Bool) (stood : Covers lo hi (upTo basis (newer ++ [e]))) (below : e.at_ ≤ basis)
    (order : ∀ v ∈ newer, e.at_ ≤ v.at_) (left : ∀ v, keep v = false → v.at_ < e.at_) :
    within lo hi (show_ (((newer ++ [e]) ++ older).filter keep)) = within lo hi (show_ ((newer ++ [e]) ++ older)) ∧
      within lo hi (show_ (upTo basis (((newer ++ [e]) ++ older).filter keep))) =
        within lo hi (show_ (upTo basis ((newer ++ [e]) ++ older))) := by
  have last : upTo basis (newer ++ [e]) = upTo basis newer ++ [e] := by
    simp [upTo, List.filter_append, below]
  constructor
  · refine a_read_may_leave_older_versions lo hi newer older e keep ?_ order left
    intro t from_ to_
    exact shown_beside t (fun v => decide (v.at_ ≤ basis)) (newer ++ [e]) (stood t from_ to_)
  · have split : upTo basis ((newer ++ [e]) ++ older) = (upTo basis newer ++ [e]) ++ upTo basis older := by
      rw [← last]
      simp only [upTo, List.filter_append]
    rw [upTo_filter, split]
    refine a_read_may_leave_older_versions lo hi (upTo basis newer) (upTo basis older) e keep ?_ ?_ left
    · rw [← last]
      exact stood
    · intro v among
      exact order v ((List.mem_filter.mp among).1)

/-- Such a read holds every version written after the basis, so it finds a change if there is one. -/
theorem a_change_since_the_basis_is_read (basis : Nat) (e v : Version V) (keep : Version V → Bool) (below : e.at_ ≤ basis)
    (left : ∀ v, keep v = false → v.at_ < e.at_) (after : basis < v.at_) : keep v = true := by
  cases kept : keep v with
  | true => rfl
  | false => exact absurd (left v kept) (Nat.not_lt.mpr (Nat.le_of_lt (Nat.lt_of_le_of_lt below after)))

/-- A version after the basis must not end the read: what stood at the basis lies below it. -/
theorem a_newer_version_does_not_settle_the_basis :
    let old : Version Nat := ⟨0, 10, false, 1, 7⟩
    let new : Version Nat := ⟨0, 10, false, 3, 8⟩
    (show_ (upTo 2 ([new, old].filter (fun v => opens 3 (some v.at_)))) 5).map Version.value = none ∧
      (show_ (upTo 2 [new, old]) 5).map Version.value = some 7 :=
  ⟨rfl, rfl⟩

end RTDB.Read.BelievedRead
