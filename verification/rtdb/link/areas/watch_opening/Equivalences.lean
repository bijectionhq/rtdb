import RTDB.Link.Generated
import RTDB.Read.WatchOpening

/-! The opening of a database subscription. `pool_watch/subscription/opening.rs` `unreported` decides what the round
sent after the first feed sample adds (Lean `WatchOpening.unreported`), and `opening_reaches` carries the coverage
theorem back to it. -/

namespace RTDB.Link.watch_opening

theorem link_unreported (held committed : Nat) :
    unreported held committed = RTDB.Read.WatchOpening.unreported held committed := by
  simp [unreported, RTDB.Read.WatchOpening.unreported]

/-- A commit after the starting cut and at or below the round's end is reached by the production opening. -/
theorem opening_reaches {held committed commit : Nat} (after : held < commit) (within : commit ≤ committed) :
    unreported held committed = some committed := by
  rw [link_unreported, RTDB.Read.WatchOpening.unreported, ite_eq_left (Nat.lt_of_lt_of_le after within)]

#print axioms link_unreported
#print axioms opening_reaches

end RTDB.Link.watch_opening
