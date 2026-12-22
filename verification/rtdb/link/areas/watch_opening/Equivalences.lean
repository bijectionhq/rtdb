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

/-- `follow` is the run of `Reported::report` over the feed's entries: each reports what `unreported` owes and moves there. -/
theorem follow_is_reported (held entry : Nat) (rest : List Nat) :
    RTDB.Read.WatchOpening.follow held (entry :: rest) =
      match unreported held entry with
      | some position => position :: RTDB.Read.WatchOpening.follow position rest
      | none => RTDB.Read.WatchOpening.follow held rest := by
  rw [link_unreported, RTDB.Read.WatchOpening.follow]
  by_cases past : held < entry <;> simp [RTDB.Read.WatchOpening.unreported, past]

#print axioms link_unreported
#print axioms follow_is_reported
#print axioms opening_reaches

end RTDB.Link.watch_opening
