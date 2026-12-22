import Std

/-!
# A disposed database is closed to children before its erase ledger goes

A fork reads its ancestors' erase ledgers to mask the rows they erased. The disposal of a database deletes that ledger once
nothing is linked to it, and a birth attempt that outlived its fork edge can still ask for a link.

`close_to_readers`, `close_to_children`, a link and an edge are compare-and-swaps of the parent's one lineage register, so a
step below is one of them, or the deletion of one ledger object. A crash is a run that takes no further step. `linked`
counts the children that joined and `edges` the open fork edges. A disposal closes the database before it asks who reads it,
while a fork can still be under way, and only a child whose edge is open joins after that. `judge` is the answer of
`close_to_children` that nothing is linked. An unlink of a child that never joined counts it on the register for a while, and
that is no step here.

* `a_linked_child_reads_the_whole_ledger`: while a child is linked, no object of the ledger is gone.
* `a_child_linked_during_the_sweep_misses_an_erase`: with only a reading of the register before the sweep, one can be.
-/

namespace RTDB.Erase.ClosedLineage

structure Database where
  linked : Nat
  edges : Nat
  closed : Bool
  /-- The sweep read the closed register with nothing linked to it. -/
  judged : Bool
  /-- No object of the erase ledger was deleted. -/
  whole : Bool

def born : Database := ⟨0, 0, false, false, true⟩

inductive Step : Database → Database → Prop where
  | openEdge {d : Database} (opens : d.closed = false) : Step d { d with edges := d.edges + 1 }
  | closeEdge {d : Database} (n : Nat) (one : d.edges = n + 1) : Step d { d with edges := n }
  | link {d : Database} (admits : d.closed = false ∨ 0 < d.edges) : Step d { d with linked := d.linked + 1 }
  | leave {d : Database} (n : Nat) (one : d.linked = n + 1) : Step d { d with linked := n }
  | close {d : Database} : Step d { d with closed := true }
  | judge {d : Database} (over : d.closed = true) (free : d.linked = 0 ∧ d.edges = 0) : Step d { d with judged := true }
  | sweep {d : Database} (over : d.judged = true) : Step d { d with whole := false }

inductive Run : Database → Prop where
  | start : Run born
  | next {before after : Database} (rest : Run before) (step : Step before after) : Run after

structure Inv (d : Database) : Prop where
  alone : d.judged = true → d.closed = true ∧ d.linked = 0 ∧ d.edges = 0
  kept : d.judged = false → d.whole = true

theorem run_inv {d : Database} (run : Run d) : Inv d := by
  induction run with
  | start => exact ⟨(fun h => nomatch h), fun _ => rfl⟩
  | next _ step inv =>
    cases step with
    | openEdge opens => exact ⟨fun h => absurd (opens.symm.trans (inv.alone h).1) Bool.false_ne_true, inv.kept⟩
    | closeEdge n one => exact ⟨fun h => absurd ((inv.alone h).2.2.symm.trans one) (Nat.succ_ne_zero n).symm, inv.kept⟩
    | link admits =>
      refine ⟨fun h => ?_, inv.kept⟩
      rcases admits with open_ | edge
      · exact absurd (open_.symm.trans (inv.alone h).1) Bool.false_ne_true
      · exact absurd (inv.alone h).2.2 (Nat.pos_iff_ne_zero.mp edge)
    | leave n one => exact ⟨fun h => absurd ((inv.alone h).2.1.symm.trans one) (Nat.succ_ne_zero n).symm, inv.kept⟩
    | close => exact ⟨fun h => ⟨rfl, (inv.alone h).2⟩, inv.kept⟩
    | judge over free => exact ⟨fun _ => ⟨over, free⟩, fun h => nomatch h⟩
    | sweep over => exact ⟨inv.alone, fun h => absurd (h.symm.trans over) Bool.false_ne_true⟩

theorem a_linked_child_reads_the_whole_ledger {d : Database} (run : Run d) (child : 0 < d.linked) : d.whole = true := by
  have inv := run_inv run
  cases read : d.judged with
  | false => exact inv.kept read
  | true => exact absurd (inv.alone read).2.1 (Nat.pos_iff_ne_zero.mp child)

/-- The sweep as it was: it read once that nothing is linked, and deleted under that reading. -/
inductive Unclosed : Database → Database → Prop where
  | link {d : Database} : Unclosed d { d with linked := d.linked + 1 }
  | sweep {d read : Database} (free : read.linked = 0) : Unclosed d { d with whole := false }

theorem a_child_linked_during_the_sweep_misses_an_erase :
    ∃ mid last, Unclosed born mid ∧ Unclosed mid last ∧ 0 < last.linked ∧ last.whole = false :=
  ⟨_, _, .link, .sweep (read := born) rfl, Nat.one_pos, rfl⟩

end RTDB.Erase.ClosedLineage
