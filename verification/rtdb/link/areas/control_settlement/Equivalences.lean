import RTDB.Link.Generated
import RTDB.Cell.Settlement

/-! The last writes of a fence installation and of a founder entry. `cell-records/src/settlement.rs` decides each next
write, and `RTDB.Cell.Settlement` states what no sequence of them does. -/

namespace RTDB.Link.control_settlement

theorem link_drop_over (named hidden : Option (Vector UInt8 32)) :
    drop_over named hidden ↔ Cell.Settlement.dropOver named hidden := by
  cases hidden <;> simp [drop_over, Cell.Settlement.dropOver]

def installationOf : Cell.Settlement.Installation -> Installation
  | .unrecorded => .Unrecorded
  | .pending own => .Pending own
  | .installed => .Installed

def installStepOf : Cell.Settlement.InstallStep -> InstallStep
  | .answer => .Answer
  | .settle => .Settle
  | .propose => .Propose
  | .create => .Create

theorem link_install_step (held : Cell.Settlement.Installation) (registered : Bool) :
    install_step (installationOf held) registered = installStepOf (Cell.Settlement.installStep held registered) := by
  cases held with
  | unrecorded => cases registered <;> simp [install_step, Cell.Settlement.installStep, installationOf, installStepOf]
  | installed => simp [install_step, Cell.Settlement.installStep, installationOf, installStepOf]
  | pending own =>
    cases registered <;> cases own <;>
      simp [install_step, Cell.Settlement.installStep, installationOf, installStepOf]

theorem link_entry_settles (signed current : Nat) :
    entry_settles signed current <-> Cell.Settlement.entrySettles signed current = true := by
  simp [entry_settles, Cell.Settlement.entrySettles]

theorem link_check_successor (expected current : Nat) :
    check_successor expected current ↔ Cell.Settlement.checkSuccessor expected current := by
  simp [check_successor, Cell.Settlement.checkSuccessor]

theorem link_refreshes_decision {Entry : Type} [DecidableEq Entry] (previous : Entry) (accepted : Option Entry) :
    refreshes_decision (accepted.map fun held => decide (held = previous)) ↔
      Cell.Settlement.refreshes previous accepted := by
  cases accepted <;> simp [refreshes_decision, Cell.Settlement.refreshes]

theorem link_same_raise (prior bound expected requested : Nat) :
    same_raise prior bound expected requested ↔ Cell.Settlement.sameRaise prior bound expected requested := by
  simp [same_raise, Cell.Settlement.sameRaise]

theorem link_live_decision (issued watermark : Int) :
    live_decision issued watermark ↔ Cell.Settlement.liveDecision issued watermark := by
  simp [live_decision, Cell.Settlement.liveDecision]

#print axioms link_same_raise
#print axioms link_live_decision
#print axioms link_check_successor
#print axioms link_refreshes_decision
#print axioms link_install_step
#print axioms link_drop_over
#print axioms link_entry_settles

end RTDB.Link.control_settlement
