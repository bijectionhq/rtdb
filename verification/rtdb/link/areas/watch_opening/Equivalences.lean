import RTDB.Link.Generated
import RTDB.Read.WatchOpening

/-! The opening of a database subscription. `pool_watch/subscription/opening.rs` `unreported` decides what the round
sent after the first feed sample adds (Lean `WatchOpening.unreported`), and `opening_reaches` carries the coverage
theorem back to it. -/

namespace RTDB.Link.watch_opening

theorem link_unreported (held committed : Nat) :
    unreported held committed = RTDB.Read.WatchOpening.unreported held committed := by
  simp [unreported, RTDB.Read.WatchOpening.unreported]

theorem link_head_progress (floor : Nat) (observed : Option Nat) :
    head_progress floor observed = RTDB.Read.WatchOpening.headProgress floor observed := by
  cases observed with
  | none => simp [head_progress, RTDB.Read.WatchOpening.headProgress]
  | some position =>
    by_cases past : floor < position
    · simp [head_progress, RTDB.Read.WatchOpening.headProgress, past, Nat.max_eq_right (Nat.le_of_lt past)]
    · simp [head_progress, RTDB.Read.WatchOpening.headProgress, past, Nat.max_eq_left (Nat.le_of_not_lt past)]

theorem link_unheld_version (byId ended : Bool) (version : Nat) :
    unheld_version byId ended version = RTDB.Read.WatchOpening.unheldVersion byId ended version := by
  cases byId <;> cases ended <;> simp [unheld_version, RTDB.Read.WatchOpening.unheldVersion]

theorem link_held_version (known : Option Nat) (unheld : Nat) :
    held_version known unheld = RTDB.Read.WatchOpening.heldVersion known unheld := by
  cases known <;> simp [held_version, RTDB.Read.WatchOpening.heldVersion]

theorem link_cursor_scope (cell pool scopeId cutId : Bool) (epoch version : Nat) :
    cursor_scope cell pool scopeId cutId epoch version ↔
      RTDB.Read.WatchOpening.cursorScope cell pool scopeId cutId epoch version := by
  simp [cursor_scope, RTDB.Read.WatchOpening.cursorScope, and_assoc]

theorem link_head_advances (prior : Option Nat) (next : Nat) :
    head_advances prior next ↔ RTDB.Read.WatchOpening.headAdvances prior next := by
  cases prior <;> simp [head_advances, RTDB.Read.WatchOpening.headAdvances]

theorem admitted_cursor_progress {cell pool scopeId cutId : Bool} {epoch version next : Nat}
    (bound : cursor_scope cell pool scopeId cutId epoch version)
    (advance : head_advances (some version) next) :
    0 < epoch ∧ epoch < next ∧ unreported version next = some next := by
  rw [link_unreported]
  exact RTDB.Read.WatchOpening.resumed_writer ((link_cursor_scope _ _ _ _ _ _).mp bound)
    ((link_head_advances _ _).mp advance)

#print axioms link_cursor_scope
#print axioms link_head_advances
#print axioms admitted_cursor_progress

theorem link_can_advance (ended : Option Bool) :
    can_advance ended ↔ RTDB.Read.WatchOpening.canAdvance ended := by
  cases ended with
  | none => simp [can_advance, RTDB.Read.WatchOpening.canAdvance]
  | some flag => cases flag <;> simp [can_advance, RTDB.Read.WatchOpening.canAdvance]

theorem link_needs_proof (admitted : Option Bool) :
    needs_proof admitted ↔ RTDB.Read.WatchOpening.needsProof admitted := by
  cases admitted with
  | none => simp [needs_proof, RTDB.Read.WatchOpening.needsProof]
  | some flag => cases flag <;> simp [needs_proof, RTDB.Read.WatchOpening.needsProof]

theorem link_report_missing (absent requested : Bool) :
    report_missing absent requested ↔ RTDB.Read.WatchOpening.reportMissing absent requested := by
  simp [report_missing, RTDB.Read.WatchOpening.reportMissing]

theorem first_version_and_repeat (byId ended : Bool) (version : Nat) (positive : 0 < version) :
    (unreported (held_version none (unheld_version byId ended version)) version = some version ↔
      byId = true ∨ ended = true) ∧
    unreported (held_version (some version) (unheld_version byId ended version)) version = none := by
  rw [link_unheld_version, link_unreported, link_unreported, link_held_version, link_held_version]
  exact ⟨RTDB.Read.WatchOpening.first_version_owed byId ended version positive,
    RTDB.Read.WatchOpening.held_version_not_repeated version _⟩

theorem resumed_exclusion (ended : Option Bool) (absent requested : Bool) :
    can_advance ended ∧ needs_proof (some false) ∧ report_missing absent requested ↔
      ended ≠ some true ∧ absent = true ∧ requested = true := by
  rw [link_can_advance, link_needs_proof, link_report_missing]
  exact RTDB.Read.WatchOpening.resumed_exclusion ended absent requested

theorem missing_commit_is_owed (start recorded commit : Nat) (cursor sealEnd : Option Nat)
    (afterStart : start < commit) (afterCursor : cursor.getD start < commit)
    (covered : commit ≤ recorded ∨ commit ≤ sealEnd.getD recorded) :
    unreported (head_progress start cursor) (head_progress recorded sealEnd) =
      some (head_progress recorded sealEnd) := by
  rw [link_unreported, link_head_progress, link_head_progress]
  exact RTDB.Read.WatchOpening.head_read_reaches start recorded commit cursor sealEnd afterStart afterCursor covered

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
#print axioms link_head_progress
#print axioms link_unheld_version
#print axioms link_held_version
#print axioms link_can_advance
#print axioms link_needs_proof
#print axioms link_report_missing
#print axioms first_version_and_repeat
#print axioms resumed_exclusion
#print axioms missing_commit_is_owed
#print axioms follow_is_reported
#print axioms opening_reaches

theorem link_includes_database (selected : Option Nat) (database : Nat) :
    includes_database selected database ↔ RTDB.Read.WatchOpening.includesDatabase selected database := by
  cases selected <;> simp [includes_database, RTDB.Read.WatchOpening.includesDatabase]

#print axioms link_includes_database

end RTDB.Link.watch_opening
