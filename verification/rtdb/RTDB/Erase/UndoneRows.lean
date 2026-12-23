import Std

/-!
# An erase by unit leaves no stored row out

An erase by unit names the versions that its decision finds through the unit postings: those of every live, redefined and
dropped typed table of the history that stands. A table that no typed definition can name has no postings. An earlier build
let a native write attach units there, so the purge searches each file of such a table by unit (`Erased::unposted_tables`). A restore in place takes the versions of an interval out of that history. No
decision finds them, and their file stays stored. So the purge searches files by unit, and this law says which files are enough.

A restore back to `cap`, recorded at `marker`, undid the versions strictly between the two. `through` is the position a cap is
compared with, at or above every version of the file.

* `an_older_root_searches_every_undone_row`: a file of an older root that holds an undone version overlaps the interval
  (`may_hold_undone`).
* `the_newest_root_searches_every_undone_row`: a file of the newest root that holds one lies under a cap below its rows.
* `every_stored_row_is_named_or_searched`: together with the entry, no stored version with a closed unit is left out.
* `the_entry_alone_misses_an_undone_row`: the entry alone is not enough, whatever the decision finds.

Two premises are contracts of production code. Verus `decided_once` proves `tight`, that the one cap of a file admits only what
the restore's cap admits (`ForkCap::tightest`), and the step of `merged`, that a cap leaves nothing of a row above its cut
(`ForkCap::leaves`, `an_undone_row_is_left_out`). `compaction_step` proves that a merge writes no row that was found hidden
(`row_fate::judge`). So a file admitted from the marker on holds no undone version. And a unit filter has no false negative:
Verus `dated_file` proves that a filter finds each value that was added to it (`an_added_value_is_found`).

Premises, read in the source: a row above the cut carries its position, the first and last version of a file bound its rows,
each writer of a base file adds the unit of every row it writes, and the bitmap of a filter is a set and survives its encoding.
`standing` is the seek of the postings. `unposted` is `may_hold_attachment_versions`: the table's name alone decides it.
-/

namespace RTDB.Erase.UndoneRows

structure Span where
  cap : Nat
  marker : Nat

structure File where
  first : Nat
  through : Nat
  admitted : Nat
  holds : Nat → Prop

def undoes (span : Span) (v : Nat) : Prop := span.cap < v ∧ v < span.marker

def undone (spans : List Span) (v : Nat) : Prop := ∃ span ∈ spans, undoes span v

/-- `Lineage::may_hold_undone`. -/
def mayHold (spans : List Span) (file : File) : Prop := ∃ span ∈ spans, span.cap < file.through ∧ file.first < span.marker

/-- The newest root judges a file by the cap that lies on it. -/
def capped (cap : Option Nat) (file : File) : Prop := ∃ position, cap = some position ∧ position < file.through

def Bounded (file : File) : Prop := ∀ v, file.holds v → file.first ≤ v ∧ v ≤ file.through

theorem an_older_root_searches_every_undone_row {spans : List Span} {file : File} {v : Nat}
    (bounded : Bounded file) (held : file.holds v) (gone : undone spans v) : mayHold spans file := by
  obtain ⟨span, listed, low, high⟩ := gone
  obtain ⟨first, last⟩ := bounded v held
  exact ⟨span, listed, Nat.lt_of_lt_of_le low last, Nat.lt_of_le_of_lt first high⟩

theorem the_newest_root_searches_every_undone_row {spans : List Span} {file : File} {cap : Option Nat} {v : Nat}
    (bounded : Bounded file)
    (tight : ∀ span ∈ spans, file.admitted < span.marker → ∃ position, cap = some position ∧ position ≤ span.cap)
    (merged : ∀ span ∈ spans, span.marker ≤ file.admitted → ∀ v, file.holds v → ¬ undoes span v)
    (held : file.holds v) (gone : undone spans v) : capped cap file := by
  obtain ⟨span, listed, inside⟩ := gone
  by_cases before : file.admitted < span.marker
  · obtain ⟨position, lies, below⟩ := tight span listed before
    exact ⟨position, lies, Nat.lt_of_le_of_lt below (Nat.lt_of_lt_of_le inside.1 (bounded v held).2)⟩
  · exact absurd inside (merged span listed (Nat.le_of_not_lt before) v held)

theorem every_stored_row_is_named_or_searched {spans : List Span} {file : File} {carries named : Nat → Prop} {posted searched : Prop}
    (standing : posted → ∀ v, file.holds v → carries v → ¬ undone spans v → named v)
    (unposted : ¬ posted → ∀ v, file.holds v → carries v → searched)
    (search : ∀ v, file.holds v → undone spans v → searched)
    {v : Nat} (held : file.holds v) (attached : carries v) : named v ∨ searched := by
  by_cases gone : undone spans v
  · exact Or.inr (search v held gone)
  · by_cases indexed : posted
    · exact Or.inl (standing indexed v held attached gone)
    · exact Or.inr (unposted indexed v held attached)

/-- A decision that names all that stands leaves this version stored and unnamed. -/
theorem the_entry_alone_misses_an_undone_row :
    ∃ (spans : List Span) (file : File) (v : Nat),
      Bounded file ∧ file.holds v ∧ undone spans v ∧ mayHold spans file ∧ ¬ (file.holds v ∧ ¬ undone spans v) := by
  have gone : undone [⟨4, 9⟩] 6 := ⟨⟨4, 9⟩, List.mem_singleton.mpr rfl, by decide, by decide⟩
  have bounded : Bounded ⟨6, 6, 7, fun v => v = 6⟩ := fun v held => ⟨Nat.le_of_eq held.symm, Nat.le_of_eq held⟩
  exact ⟨[⟨4, 9⟩], ⟨6, 6, 7, fun v => v = 6⟩, 6, bounded, rfl, gone,
    an_older_root_searches_every_undone_row bounded rfl gone, fun named => named.2 gone⟩

end RTDB.Erase.UndoneRows
