import RTDB.Erase.NamingEntries
import RTDB.Writer.RecordShape

namespace RTDB.Writer.RecordShape

/-- In the row history, excluding receipt dependencies, the append check supplies the index premise
    of the naming law for every put and delete. -/
theorem checked_rows_are_posted {Table Unit : Type} {indexed : Table → Bool}
    {log : Nat → List (RTDB.Erase.NamingEntries.Change Table Unit)}
    {posting : Table → Unit → Nat → Prop} {first : Nat}
    (admitted : ∀ v, first ≤ v → ∀ c ∈ log v,
      putUnits (some c.2.length) false (indexed c.1) ∨ deleteUnits c.2.length (indexed c.1))
    (posts : ∀ v, ∀ c ∈ log v, indexed c.1 = true → ∀ u ∈ c.2, posting c.1 u v)
    {v : Nat} (recent : first ≤ v) {c : RTDB.Erase.NamingEntries.Change Table Unit}
    (listed : c ∈ log v) {u : Unit} (carried : u ∈ c.2) : posting c.1 u v := by
  have checked : ∀ t, first ≤ t → ∀ change ∈ log t, change.2 ≠ [] → indexed change.1 = true := by
    intro t since change inLog nonempty
    have ok := admitted t since change inLog
    simpa [putUnits, deleteUnits, noUnits, List.length_eq_zero_iff, nonempty] using ok
  exact RTDB.Erase.NamingEntries.every_unit_is_posted
    (indexed := fun table => indexed table = true) checked posts recent listed carried

end RTDB.Writer.RecordShape
