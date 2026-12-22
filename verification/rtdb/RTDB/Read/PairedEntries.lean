import RTDB.Read.SignedCount

/-!
# Each version's assertion meets its retraction

`SignedCount` adds signs and gets the number of rows, on the premise `Kept`: a version of the range has its assertion,
and its retraction where it ended, each once. This file derives the premise from the way a write derives entries.

`derived` is the fold of `rtdb_index::derive::derive_event` over the later edits of one version, seen at one valid
instant. By Verus `ended_slices` the slices an edit retracts, less the ones it asserts, are exactly the instants the
version held that the edit covers. So at one instant an edit adds a minus where it covers the instant and the version
still held it, and nothing otherwise.

A pruning merge drops versions no reader can see. Their entries go with them only where the merge owns all of them.
`a_merge_keeps_every_count` states the rule, and the two histories after it show what an archived section does to a
version the merge drops although the archive holds one half of its pair.
-/

namespace RTDB.Read.PairedEntries

open RTDB.Read.SignedCount

/-- A later edit of the row: the commit that wrote it, and whether it covers the instant. -/
structure Edit where
  written : Nat
  covers : Bool

/-- The entries the later edits write for a version, while it `holds` the instant. -/
def derived {Version : Type} (version : Version) : Bool → List Edit → List (Entry Version)
  | _, [] => []
  | false, _ :: rest => derived version false rest
  | true, edit :: rest =>
      if edit.covers then ⟨version, edit.written, false⟩ :: derived version false rest
      else derived version true rest

/-- The first later edit that covers the instant ends the version there. -/
def ended : List Edit → Option Nat
  | [] => none
  | edit :: rest => if edit.covers then some edit.written else ended rest

theorem an_ended_version_writes_no_more {Version : Type} (version : Version) (edits : List Edit) :
    derived version false edits = [] := by
  induction edits with
  | nil => rfl
  | cons edit rest ih => simpa [derived] using ih

/-- An edit takes from a version the instants it covers, and no other. -/
def Takes (before after covers : Int → Bool) : Prop := ∀ instant, after instant = (before instant && !covers instant)

/-- One step of `derived`: at an instant the version held and no longer holds, the slices retracted less the slices
asserted are one minus, and at every other instant they add nothing. -/
theorem a_step_is_derived {Version : Type} (version : Version) (before after covers : Int → Bool)
    (takes : Takes before after covers) (written : Nat) (rest : List Edit) (instant : Int) :
    derived version (before instant) (⟨written, covers instant⟩ :: rest)
      = (if before instant && !after instant then [⟨version, written, false⟩] else [])
        ++ derived version (after instant) rest := by
  rw [takes instant]
  cases before instant <;> cases covers instant <;> simp [derived, an_ended_version_writes_no_more]

theorem a_version_is_retracted_once {Version : Type} (version : Version) (edits : List Edit) :
    derived version true edits = (match ended edits with
      | none => []
      | some gone => [⟨version, gone, false⟩]) := by
  induction edits with
  | nil => rfl
  | cons edit rest ih =>
      by_cases covers : edit.covers = true
      · simp [derived, ended, covers, an_ended_version_writes_no_more]
      · simp [derived, ended, covers, ih]

theorem it_ends_after_it_was_written (born : Nat) (edits : List Edit)
    (later : ∀ edit ∈ edits, born < edit.written) (gone : Nat) (ends : ended edits = some gone) : born < gone := by
  induction edits with
  | nil => simp [ended] at ends
  | cons edit rest ih =>
      by_cases covers : edit.covers = true
      · simp [ended, covers] at ends
        have first := later edit (List.mem_cons_self ..)
        omega
      · simp [ended, covers] at ends
        exact ih (fun other held => later other (List.mem_cons_of_mem edit held)) ends

/-- The premise of a count: the entries that a version's put and the later edits of its row write are one assertion, and
one retraction where it ended. -/
theorem every_write_keeps_the_pair {Version : Type} [DecidableEq Version]
    (cut : Nat) (version : Version) (born : Nat) (edits : List Edit) (later : ∀ edit ∈ edits, born < edit.written) :
    Kept cut (⟨version, born, true⟩ :: derived version true edits) version ⟨born, ended edits⟩ := by
  rw [a_version_is_retracted_once]
  cases ends : ended edits with
  | none => simp [Kept, net]
  | some gone =>
      refine ⟨it_ends_after_it_was_written born edits later gone ends, ?_⟩
      simp [net]

theorem total_append {Version : Type} (cut : Nat) (first second : List (Entry Version)) :
    total cut (first ++ second) = total cut first + total cut second := by
  induction first with
  | nil => simp [total]
  | cons entry rest ih =>
      simp only [List.cons_append, total, ih]
      omega

/-- A merge replaces the entries `inside` it by `merged` and leaves those of the archive as they are. Where it drops only
versions of which it owns both entries, and both lie at or below the oldest cut a reader takes, no count changes. -/
theorem a_merge_keeps_every_count {Version : Type}
    (cut oldest : Nat) (dropped : List (Version × Nat × Nat)) (merged archive : List (Entry Version))
    (reader : oldest ≤ cut) (past : ∀ pair ∈ dropped, pair.2.1 ≤ oldest ∧ pair.2.2 ≤ oldest) :
    total cut ((dropped.flatMap fun pair => [⟨pair.1, pair.2.1, true⟩, ⟨pair.1, pair.2.2, false⟩]) ++ merged ++ archive)
      = total cut (merged ++ archive) := by
  induction dropped with
  | nil => simp
  | cons pair rest ih =>
      have both := past pair (List.mem_cons_self ..)
      have next := ih (fun other held => past other (List.mem_cons_of_mem pair held))
      have same := a_dropped_pair_changes_no_later_count cut oldest pair.1 pair.2.1 pair.2.2
        ((rest.flatMap fun pair => [⟨pair.1, pair.2.1, true⟩, ⟨pair.1, pair.2.2, false⟩]) ++ merged ++ archive)
        reader both.1 both.2
      simpa [List.flatMap_cons] using same.trans next

/-- One row was put at 1, 2 and 3, so it counts once at 3. The archive holds the first put. A merge that takes the third
put's entries from its own rows alone writes no retraction of the first one, and the row counts twice. -/
theorem a_merge_that_forgets_the_archive_counts_a_row_twice :
    total 3 ([(⟨1, 1, true⟩ : Entry Nat)] ++ [⟨1, 2, false⟩, ⟨2, 2, true⟩, ⟨2, 3, false⟩, ⟨3, 3, true⟩]) = 1 ∧
      total 3 ([(⟨1, 1, true⟩ : Entry Nat)] ++ [⟨3, 3, true⟩]) = 2 := by
  constructor <;> rfl

/-- The archive holds the second put, which retracted the first. A merge that drops the first put with its assertion
leaves that retraction alone, and the row counts for nothing. -/
theorem a_retraction_left_in_the_archive_hides_a_row :
    total 3 ([(⟨1, 2, false⟩ : Entry Nat), ⟨2, 2, true⟩] ++ [⟨1, 1, true⟩, ⟨2, 3, false⟩, ⟨3, 3, true⟩]) = 1 ∧
      total 3 ([(⟨1, 2, false⟩ : Entry Nat), ⟨2, 2, true⟩] ++ [⟨2, 3, false⟩, ⟨3, 3, true⟩]) = 0 := by
  constructor <;> rfl

end RTDB.Read.PairedEntries
