set_option autoImplicit false

namespace RTDB.Read.SeriesWindow

/-- A commit before the requested present cannot judge the read. -/
def tooEarly (start : Option Int) (commit : Int) : Prop :=
  ∃ first, start = some first ∧ commit < first

/-- The answer lasts strictly until the next sample, or indefinitely if none follows. -/
def beforeNext (ahead : Option Int) (commit : Int) : Prop :=
  ∀ next, ahead = some next → commit < next

/-- The first later sample suffices to decide whether any sample intervenes. -/
theorem present_interval (samples : Int → Prop) (read commit : Int) (ahead : Option Int)
    (later : ∀ next, ahead = some next → samples next ∧ read < next)
    (least : ∀ t, samples t → read < t → ∃ next, ahead = some next ∧ next ≤ t) :
    (¬ tooEarly (some read) commit ∧ beforeNext ahead commit) ↔
      read ≤ commit ∧ ¬ ∃ t, samples t ∧ read < t ∧ t ≤ commit := by
  constructor
  · rintro ⟨ordered, lasts⟩
    refine ⟨?_, ?_⟩
    · have lower : ¬ commit < read := fun h => ordered ⟨read, rfl, h⟩
      omega
    · rintro ⟨t, seen, after, reached⟩
      obtain ⟨next, eq, bound⟩ := least t seen after
      have := lasts next eq
      omega
  · rintro ⟨ordered, gap⟩
    constructor
    · rintro ⟨first, eq, early⟩
      cases eq
      omega
    · intro next eq
      obtain ⟨seen, after⟩ := later next eq
      have upper : ¬ next ≤ commit := fun h => gap ⟨next, seen, after, h⟩
      omega

#print axioms present_interval

end RTDB.Read.SeriesWindow
