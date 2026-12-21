import RTDB.System.Multi.SeatedOpening
import RTDB.System.Multi.RootPublication

set_option autoImplicit false

namespace RTDB.System.Multi.Withdrawal

open Schedule RootPublication
open NativePublication (Tagged)
noncomputable section

/-- Local withdrawal needs no observation of a remote fence.
The interval ends at the next claim attempt, even if it fails. -/
theorem stopped {w : W} (gone : w.phase = .withdrawn) (es : List Event)
    (nc : ∀ e ∈ es, ∀ root wall, e ≠ .claim root wall) :
    exec fixed w es = w ∧ ∀ entry, ¬ Appends (exec fixed w es) entry := by
  have stable : exec fixed w es = w := by
    induction es with
    | nil => rfl
    | cons e es ih =>
      show exec fixed (step fixed w e) es = w
      rw [withdrawn_stays gone e (nc e (List.mem_cons_self ..))]
      exact ih (fun x mem => nc x (List.mem_cons_of_mem _ mem))
  refine ⟨stable, ?_⟩
  rw [stable]
  intro entry appended
  have noClaim : ∀ r wall, drive w entry ≠ .claim r wall := by
    intro r wall
    cases entry <;> simp [drive] <;> split <;> simp
  have same : advance w entry = w := withdrawn_stays gone _ noClaim
  have size := congrArg List.length appended.1
  simp [same] at size

/-- Even allowing claims in the continuation, a later application append
requires both an intervening claim and a serving writer clear of the
boundary debt. Merely attempting another claim is insufficient. -/
theorem reacquired {w : W} (gone : w.phase = .withdrawn) (es : List Event)
    (d : Decision) (issued : Appends (exec fixed w es) (.tx d)) :
    (∃ root wall, Event.claim root wall ∈ es) ∧
    (exec fixed w es).phase = .serving ∧ (exec fixed w es).rs.owed = false := by
  constructor
  · apply Classical.byContradiction
    intro absent
    have nc : ∀ e ∈ es, ∀ root wall, e ≠ .claim root wall := by
      rintro e mem root wall rfl
      exact absent ⟨root, wall, mem⟩
    exact (stopped gone es nc).2 _ issued
  · apply appends
    apply Classical.byContradiction
    intro blocked
    let after := exec fixed w es
    have unchanged : (advance after (.tx d)).log = after.log := by
      change (after.onTx fixed d).log = _
      have no : ¬ canAppend fixed after := blocked
      rw [W.onTx, ite_eq_right no]
      split <;> rfl
    have grew : (advance after (.tx d)).log = after.log ++ [.tx d] := issued.1
    rw [unchanged] at grew
    have size := congrArg List.length grew
    simp at size

theorem failedReclaim (w : W) (root : Root) (wall : Nat) (es : List Event)
    (nc : ∀ e ∈ es, ∀ r t, e ≠ .claim r t) :
    let attempt := w.onWithdraw.onClaim fixed root wall
    attempt.rs.owed = true ∧
      ∀ entry, ¬ Appends (exec fixed (attempt.onBoundaryFails fixed) es) entry := by
  intro attempt
  have failed : (attempt.onBoundaryFails fixed).phase = .withdrawn := by
    simp [attempt, W.onBoundaryFails, W.onClaim, W.reopen, fixed]
  exact ⟨rfl, (stopped failed es nc).2⟩

/-- Keep the actual captured epoch, applied window and cursor. Even a
fully settled reservation cannot be reused after giving up this seat. -/
theorem withdrawnReservation {epoch ack : Nat} (r : Reservation epoch ack) (es : List Event)
    (nc : ∀ e ∈ es, ∀ root wall, e ≠ .claim root wall) :
    let after := exec fixed r.writer.onWithdraw es
    after = r.writer.onWithdraw ∧ (∀ entry, ¬ Appends after entry) ∧
      ¬ HeldPrefix after r.window epoch epoch r.appliedEpoch ack (some epoch) := by
  have serving := seatPhase_serving r.held.1
  have gone : r.writer.onWithdraw.phase = .withdrawn := by simp [W.onWithdraw, serving]
  obtain ⟨stable, blocked⟩ := stopped gone es nc
  refine ⟨stable, blocked, ?_⟩
  intro held
  have live := seatPhase_serving held.1
  rw [stable, gone] at live
  contradiction

theorem refused {K B : Type} (w : W) (window : Writer.Window.State K B)
    (epoch captured applied ack : Nat) (opening : Option Nat)
    (failed : captured ≠ epoch ∨ epoch < applied ∨ opening = none) :
    ¬ HeldPrefix w window epoch captured applied ack opening := by
  rintro ⟨phase, opened, current, _⟩
  have serving := seatPhase_serving phase
  have same : epoch = captured := by simpa [W.seatPhase, serving] using phase
  rcases failed with stale | moved | missing
  · exact stale same.symm
  · exact Nat.not_lt_of_ge current moved
  · rw [missing] at opened
    contradiction

/-- Local closure, sampling or report failure cannot supply a serving
opening, even when the ordinary grant and window still look current. -/
theorem failedOpen {E : Type} {epoch ack : Nat} (r : Reservation epoch ack)
    (through retired : Nat) (closure : Except E RecoveredImage.Ledger)
    (reporter : Option (WriterOpening.Reporter E))
    (sample : RecoveredImage.Ledger → Except E Due.Report.Input)
    (failed : WriterOpening.postOpen epoch through closure reporter sample = .unseated) :
    let phase := WriterOpening.postOpen epoch through closure reporter sample
    WriterOpening.ordinary phase .serving retired epoch = false ∧
      r.writer.seatPhase epoch ≠ phase := by
  have serving := r.held.1
  simp [failed, WriterOpening.ordinary, serving]

variable {D : Type}

/-- A stale epoch cannot even stage an edit, regardless of clock samples.
This is a property of the register projection, independent of local phase. -/
theorem fenced (p : Plan) (catalog : D) (prior : Tagged D) (c : Checks)
    (stale : p.epoch < prior.value.epoch) :
    p.finish catalog prior c = prior := by
  have pending : p.pending catalog prior = prior := by
    simp [Plan.pending, NativePublication.write, NativePublication.cas, stale]
  have registered : p.registered catalog prior = prior := by
    simp [Plan.registered, pending, NativePublication.write, NativePublication.cas, stale]
  simp [Plan.finish, pending, registered]

private theorem late_margin {issued now : Nat} (late : issued + 600000000 ≤ now) :
    margin issued now = false := by
  apply decide_eq_false
  intro active
  have bound := Nat.add_le_add_right late 300000000
  rw [Nat.add_assoc] at bound
  exact (Nat.not_lt.mpr bound) active.2

theorem beforePut (p : Plan) (catalog : D) (prior : Tagged D) (c : Checks)
    (late : c.tableIssued + 600000000 ≤ c.tableCheck ∨
      c.rootIssued + 600000000 ≤ c.beforePut) :
    p.finish catalog prior c = prior := by
  have failed : c.canStage = false := by
    rcases late with table | root
    · simp [Checks.canStage, late_margin table]
    · simp [Checks.canStage, late_margin root]
  simp [Plan.finish, Checks.accepts, failed]

/-- At the final check the certified put has already happened.
A fresh register lookup distinguishes this branch from a lost reply.
Neither result says that the bytes have reached a particular reader. -/
theorem overtaken {p : Plan} (catalog : D) {prior : Tagged D} (c : Checks)
    (fresh : prior.value.epoch ≤ p.epoch)
    (free : (prior.value.roots p.id.through).winner = none)
    (ready : p.unrooted = none) (ordered : p.id.through ≤ p.start)
    (stage : c.canStage = true)
    (late : c.rootIssued + 600000000 ≤ c.beforeAppend ∨
      c.planned ≠ c.refreshed ∨ c.sketchDrops ≠ []) :
    let book := p.finish catalog prior c
    let slot := book.value.roots p.id.through
    book = p.pending catalog prior ∧ slot.protects catalog ∧ slot.winner = none ∧
      ((p.registered catalog prior).value.roots p.id.through).winner = some catalog := by
  have failed : c.accepts = false := by
    rcases late with clock | mark | drops
    · simp [Checks.accepts, late_margin clock]
    · simp [Checks.accepts, mark]
    · simp [Checks.accepts, drops]
  have pending : p.finish catalog prior c = p.pending catalog prior := by
    simp [Plan.finish, failed, stage]
  dsimp only
  rw [pending]
  have held := staged (catalog := catalog) fresh
  exact ⟨rfl, held.1, held.2.trans free, winner fresh free ready ordered⟩

end
end RTDB.System.Multi.Withdrawal
