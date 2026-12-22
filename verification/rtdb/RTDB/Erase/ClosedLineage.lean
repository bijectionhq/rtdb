import Std

/-!
# A disposed database is closed to children before its erase ledger goes

A fork reads its ancestors' erase ledgers to mask the rows they erased. The disposal of a database deletes that ledger once
nothing is linked to it, and a birth attempt that outlived its fork edge can still ask for a link.

`close_to_children` and a link are compare-and-swaps of the parent's one lineage register, so a step below is one of them,
or the deletion of one ledger object. A crash is a run that takes no further step. `linked` counts the children that joined.
An unlink of a child that never joined counts it on the register for a while, and that is no step here.

* `a_linked_child_reads_the_whole_ledger`: while a child is linked, no object of the ledger is gone.
* `a_child_linked_during_the_sweep_misses_an_erase`: with only a reading of the register before the sweep, one can be.
-/

namespace RTDB.Erase.ClosedLineage

structure Database where
  linked : Nat
  closed : Bool
  /-- No object of the erase ledger was deleted. -/
  whole : Bool

def born : Database := ⟨0, false, true⟩

inductive Step : Database → Database → Prop where
  | link {d : Database} (admits : d.closed = false) : Step d { d with linked := d.linked + 1 }
  | leave {d : Database} (n : Nat) (one : d.linked = n + 1) : Step d { d with linked := n }
  | close {d : Database} (free : d.linked = 0) : Step d { d with closed := true }
  | sweep {d : Database} (over : d.closed = true) : Step d { d with whole := false }

inductive Run : Database → Prop where
  | start : Run born
  | next {before after : Database} (rest : Run before) (step : Step before after) : Run after

structure Inv (d : Database) : Prop where
  alone : d.closed = true → d.linked = 0
  kept : d.closed = false → d.whole = true

theorem run_inv {d : Database} (run : Run d) : Inv d := by
  induction run with
  | start => exact ⟨fun h => nomatch h, fun _ => rfl⟩
  | next _ step inv =>
    cases step with
    | link admits => exact ⟨fun h => absurd (admits.symm.trans h) Bool.false_ne_true, inv.kept⟩
    | leave n one => exact ⟨fun h => absurd ((inv.alone h).symm.trans one) (Nat.succ_ne_zero n).symm, inv.kept⟩
    | close free => exact ⟨fun _ => free, fun h => nomatch h⟩
    | sweep over => exact ⟨inv.alone, fun h => absurd (h.symm.trans over) Bool.false_ne_true⟩

theorem a_linked_child_reads_the_whole_ledger {d : Database} (run : Run d) (child : 0 < d.linked) : d.whole = true := by
  have inv := run_inv run
  cases open_ : d.closed with
  | false => exact inv.kept open_
  | true => exact absurd (inv.alone open_) (Nat.pos_iff_ne_zero.mp child)

/-- The sweep as it was: it read once that nothing is linked, and deleted under that reading. -/
inductive Unclosed : Database → Database → Prop where
  | link {d : Database} : Unclosed d { d with linked := d.linked + 1 }
  | sweep {d read : Database} (free : read.linked = 0) : Unclosed d { d with whole := false }

theorem a_child_linked_during_the_sweep_misses_an_erase :
    ∃ mid last, Unclosed born mid ∧ Unclosed mid last ∧ 0 < last.linked ∧ last.whole = false :=
  ⟨_, _, .link, .sweep (read := born) rfl, Nat.one_pos, rfl⟩

end RTDB.Erase.ClosedLineage
