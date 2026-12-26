import Std

namespace RTDB.Erase.StandingHolds

/-- The ledger and wake index both covered their bounded searches. -/
def complete (ledger : Bool) (wakes : Option Bool) : Prop :=
  ledger = true ∧ wakes = some true

/-- A partial search may have missed holds even when every discovered hold fits. -/
def more (whole : Bool) (found limit : Nat) : Prop :=
  whole = false ∨ min found limit < found

theorem a_final_list_accounts_for_every_discovered_hold (ledger : Bool) (wakes : Option Bool)
    (found limit : Nat) :
    ¬ more (ledger && (wakes == some true)) found limit ↔
      complete ledger wakes ∧ min found limit = found := by
  cases wakes with
  | none => cases ledger <;> simp [more, complete]
  | some seen => cases ledger <;> cases seen <;> simp [more, complete] <;> omega

theorem an_unavailable_index_leaves_the_report_incomplete (ledger : Bool) (limit : Nat) :
    ¬ complete ledger none ∧ more (ledger && (none == some true)) 0 limit := by
  cases ledger <;> simp [complete, more]

end RTDB.Erase.StandingHolds
