import RTDB.Link.Generated
import RTDB.Transaction.WholeChange

/-! A guard counts changes after its basis.
The same pointwise rule describes an installed entry and a removed one. -/

namespace RTDB.Link.whole_change

theorem link_counts (at_ since : Nat) :
    counts at_ since ↔ RTDB.Transaction.WholeChange.counts at_ since = true := by
  simp [counts, RTDB.Transaction.WholeChange.counts]

/-- `change_one` installs a present entry.
The frame used by `alter` and `list_under` also permits absence at the edited key. -/
theorem link_defined_entry {K V : Type} [Nonempty K] [Nonempty V]
    (before after : K → Option V) (table : K) (made : Option V) :
    (∀ other, after other = defined_entry table other (before other) made) ↔
      RTDB.Transaction.WholeChange.moves (.define table made) before after := by
  simp only [RTDB.Transaction.WholeChange.moves]
  constructor
  · intro step
    refine ⟨?_, ?_⟩
    · simpa [defined_entry] using step table
    · intro other different
      simpa [defined_entry, different] using step other
  · rintro ⟨changed, kept⟩ other
    by_cases same : other = table
    · subst other
      simpa [defined_entry] using changed
    · simpa [defined_entry, same] using kept other same

/-- The nested reader equation of `two_edits_in_order` is exactly a two-record run.
Both records may name the same key, and either may delete its entry. -/
theorem two_edits_in_order {K V : Type} [Nonempty K] [Nonempty V]
    (before after : K → Option V) (x y : K) (first second : Option V) (i j : Nat) :
    (∀ other, after other = defined_entry y other (defined_entry x other (before other) first) second) ↔
      RTDB.Transaction.WholeChange.Runs [(i, .define x first), (j, .define y second)] before after := by
  constructor
  · intro step
    let middle : K → Option V := fun other => defined_entry x other (before other) first
    have left := (link_defined_entry before middle x first).mp (fun _ => rfl)
    have right := (link_defined_entry middle after y second).mp step
    exact .cons left (.cons right .nil)
  · intro run
    cases run with
    | cons left tail =>
      cases tail with
      | cons right rest =>
        cases rest
        intro other
        rw [(link_defined_entry _ _ _ _).mpr right other, (link_defined_entry _ _ _ _).mpr left other]

#print axioms two_edits_in_order
#print axioms link_counts
#print axioms link_defined_entry

end RTDB.Link.whole_change
