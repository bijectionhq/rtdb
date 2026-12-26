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

#print axioms link_counts
#print axioms link_defined_entry

end RTDB.Link.whole_change
