import RTDB.Repr.Catalog
import RTDB.Repr.Layout.LiveRowAddress

namespace RTDB.Repr.Catalog

open Layout.LiveRowAddress

def stillInTail (catalog : TableCat) (rows : List (Pos × Row)) : List (Pos × Row) :=
  rows.filter (fun row => catalog.flushed < row.1)

theorem publication_moves_only_its_adjacent_tail {catalog next : TableCat}
    {position : Pos} {publication : Publication} {tail : Tail}
    (applied : publish catalog position publication = (next, .applied))
    (included : publication.tail = some tail) (rows : List (Pos × Row)) :
    stillInTail next rows = (stillInTail catalog rows).filter (fun row => tail.upper < row.1) := by
  have outcome := publish_fn_sound catalog position publication
  rw [applied] at outcome
  have state := publish_spec catalog position publication
  rw [applied] at state
  simp [← outcome] at state
  subst next
  have adjacent := applied_requires_adjacent_tail outcome.symm included
  have forward : catalog.flushed < tail.upper := adjacent.1 ▸ adjacent.2.1
  simp only [applyPublication, included, Option.elim, stillInTail, List.filter_filter]
  apply List.filter_congr
  intro row _
  apply Bool.eq_iff_iff.mpr
  simp only [decide_eq_true_eq, Bool.and_eq_true]
  constructor
  · intro retained
    exact ⟨retained, Nat.lt_trans forward retained⟩
  · exact And.left

theorem held_row_survives_an_adjacent_publication {catalog next : TableCat}
    {position : Pos} {publication : Publication} {tail : Tail}
    (applied : publish catalog position publication = (next, .applied))
    (included : publication.tail = some tail) {before after : List (List (Pos × Row))}
    (maintenance : History before after) (row : Nat) (inSnapshot : row < before.flatten.length) :
    stillInTail next after.flatten = (stillInTail catalog after.flatten).filter (fun entry => tail.upper < entry.1) ∧
      after.flatten[row]? = before.flatten[row]? :=
  ⟨publication_moves_only_its_adjacent_tail applied included after.flatten,
    retained_ordinal_reads_the_same_row maintenance row inSnapshot⟩

#print axioms publication_moves_only_its_adjacent_tail
#print axioms held_row_survives_an_adjacent_publication

end RTDB.Repr.Catalog
