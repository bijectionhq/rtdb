import RTDB.System.Multi.FreshFlush

set_option autoImplicit false

namespace RTDB.System.Multi.CutSelection

open Schedule RootPublication

/-- At the settled due handler, the absence of both pending work and a live
decision leaves the complete record unchanged, including packet framing. -/
theorem quiet {epoch tip : Nat} (r : Reservation epoch tip)
    (free : r.writer.rs.cut = none) (clean : r.writer.rs.dirty = false) :
    Schedule.advance r.writer .cut = r.writer := by
  change r.writer.onFlush fixed = _
  simp [W.onFlush, free, clean]

/-- The Own record occupies the next slot.
The pending cut captures the old physical end and the old transaction stamp. -/
theorem fresh {epoch tip : Nat} (r : Reservation epoch tip)
    (free : r.writer.rs.cut = none) (dirty : r.writer.rs.dirty = true)
    (clear : r.writer.rs.owed = false) :
    let w := Schedule.advance r.writer .cut
    w.rs.lsn = tip + 1 ∧ w.rs.cut = some ⟨tip, r.writer.rs.stamp, false⟩ ∧
    w.rs.dirty = false ∧ w.log = r.writer.log ++ [.cut] := by
  intro w
  have allowed : canAppend fixed r.writer :=
    ⟨seatPhase_serving r.held.1, Or.inl clear⟩
  have emitted : w = r.writer.emit .cut := by
    change r.writer.onFlush fixed = _
    have ready : canAppend fixed r.writer ∧ r.writer.rs.cut = none ∧ r.writer.rs.dirty = true :=
      ⟨allowed, free, dirty⟩
    rw [W.onFlush, ite_eq_left ready]
  rw [emitted]
  change r.writer.rs.lsn + 1 = tip + 1 ∧
    some (Cut.mk r.writer.rs.lsn r.writer.rs.stamp false) = _ ∧ _
  rw [← r.held.2.2.2.1]
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- The projection borrowed by cut_upload is the same pair an owned
snapshot would supply, including when a later decision dirtied the head.
The next publication consumes the pending cut without absorbing that decision. -/
theorem resume {epoch tip : Nat} (r : Reservation epoch tip) (c : Cut)
    (pending : r.writer.rs.cut = some c)
    (newRoot : r.writer.rs.stored ≠ some (r.writer.rs.fresh c)) :
    let w := Schedule.advance r.writer .cut
    let root := w.rs.rootFor c false
    let done := absorb w.rs (.publish root)
    w = r.writer ∧ (root.through, root.stamp) = (c.through, c.stamp) ∧
    done.cut = none ∧ done.dirty = r.writer.rs.dirty ∧
    done.stamp = r.writer.rs.stamp ∧ done.lsn = tip + 1 := by
  intro w root done
  have unchanged : w = r.writer := (FreshFlush.resume r c pending).1
  have named : root = r.writer.rs.fresh c := by
    unfold root
    rw [unchanged]
    cases h : r.writer.rs.stored <;> simp [RS.rootFor, h]
  refine ⟨unchanged, by rw [named] <;> rfl, ?_⟩
  unfold done
  rw [unchanged, named]
  have selected : r.writer.rs.pending (r.writer.rs.fresh c) = some c := by
    rw [RS.pending, pending]
    exact ite_eq_left ⟨rfl, Or.inl newRoot⟩
  refine ⟨?_, rfl, rfl, congrArg (· + 1) r.held.2.2.2.1.symm⟩
  simp [absorb, selected]

/-- A decision between Own and root publication separates replay of the
pending cut from reselecting the live tip. The latter would skip two slots. -/
theorem intervening (s : RS) (d : Decision) :
    let later := absorb (absorb s .cut) (.tx d)
    later.cut = some ⟨s.lsn, s.stamp, false⟩ ∧ later.dirty = true ∧
    later.lsn = s.lsn + 2 ∧ later.lsn ≠ s.lsn := by
  intro later
  exact ⟨rfl, rfl, rfl, Nat.ne_of_gt (Nat.lt_add_of_pos_right (by decide : 0 < 2))⟩

end RTDB.System.Multi.CutSelection
