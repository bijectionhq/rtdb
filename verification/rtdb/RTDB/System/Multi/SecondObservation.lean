import RTDB.System.Multi.FirstPublication
import RTDB.System.Multi.ProducedSuffix
import RTDB.System.Multi.SecondPublication

set_option autoImplicit false

namespace RTDB.System.Multi.SecondObservation

open ProducedSuffix RootPublication

noncomputable section

set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

variable {R : Type} (r : ProducedSuffix.Run R)

/-- Compare the actual first edit with the two codec observations.
The seal input is restricted to the prefix before Own. The reply or refetch
must be available on this branch, independently of durable publication. -/
theorem path :
    let prior := r.initial.edit r.material.tag (FirstPublication.initial R) r.earlier []
      r.gates.early.debt r.gates.early.jobs
    let final := r.nextRoot.edit r.material.tag prior r.later []
      r.gates.late.debt r.gates.late.jobs
    prior.tag = 2 ∧
    SecondFlush.observed r.row r.first r.data r.prefixRows r.input.old 10 (some prior) =
      (r.input.previous.bind fun slot => slot.winner).bind (fun old =>
        (r.own r.twelve).map fun cut => (old, cut)) ∧
    r.own r.twelve = some r.frozenTip ∧
    r.readTable r.thirteen =
      r.gates.b.work.commit r.gates.b.reserve (CheckpointMaterial.before r.material.oldDigest)
        (TableCommit.repack r.material.oldDigest r.gates.b.tailDigest r.material.fileDigest) ∧
    r.nextRoot.sections r.later [] r.gates.late.debt r.gates.late.jobs =
      [(14, r.nextRoot.publish), (15, r.nextRoot.cover)] ∧
    (final.value.roots 11).winner = r.input.current.bind (fun slot => slot.winner) ∧
    (final.value.roots 11).winner = some r.input.written.catalog ∧ final.tag = 4 := by
  intro prior final
  have first := FirstPublication.complete r.input r.gates.a r.earlyFences rfl rfl
    r.gates.early.debt r.gates.early.jobs r.gates.early.done
  have second := SecondPublication.complete r.row r.first r.data r.prefixRows
    r.material.db r.material.mark r.material.oldDigest r.material.fileDigest
    r.material.hash r.material.enc r.material.tag r.earlier r.later
    r.earlyFences r.lateFences (r.reserve 11 (by decide) (by decide)) r.gates.b
    (r.reserve 13 (by decide) (by decide)) (r.reserve 14 (by decide) (by decide))
  have earlier : prior = r.input.prior := first.edit
  have later : final = r.nextRoot.register r.material.tag r.input.prior r.later := by
    dsimp only [final]
    rw [earlier]
    exact (RootAppend.quiet r.nextRoot r.material.tag r.input.prior r.later r.lateFences
      r.gates.late.debt r.gates.late.jobs r.gates.late.done
      (r.reserve 13 (by decide) (by decide)) (r.reserve 14 (by decide) (by decide))).2
  have own : r.own r.twelve = some r.frozenTip := by
    rw [Run.own, r.readTwelve] <;> rfl
  have winner : (final.value.roots 11).winner = some r.input.written.catalog := by
    rw [later]
    exact second.winner.2.1
  refine ⟨?_, ?_, own, ?_, second.sections r.gates.late.debt r.gates.late.jobs r.gates.late.done,
    winner.trans r.readback.2.2.symm, winner, ?_⟩
  · rw [earlier]
    exact first.generation
  · rw [earlier, r.readback.1, own]
    exact second.own
  · rw [Run.readTable, r.readThirteen, second.committed] <;> rfl
  · rw [later]
    exact second.winner.2.2

/-- Slot numbers alone do not identify writers. Compare the sampled occupants
at the two emissions, then transport the actual second reservation. -/
theorem sameSeat
    (before : r.gates.samples.occupant 12 r.gates.db ⟨0, 2⟩ 2 = SecondFlush.promoted)
    (after : r.gates.samples.occupant 13 r.gates.db ⟨0, 2⟩ 2 =
      Schedule.advance SecondFlush.promoted .cut) :
    let held := (r.gates.through 3 (by decide)).reserve
    Schedule.Appends held.writer .cut ∧ r.gates.b.writer = Schedule.advance held.writer .cut ∧
      r.gates.b.writer.rs = SecondFlush.frozen ∧
      ¬ Schedule.HeldPrefix r.gates.b.writer held.window 2 2 held.appliedEpoch 11 (some 2) := by
  intro held
  have prior : held.writer = SecondFlush.promoted := before
  have next : r.gates.b.writer = Schedule.advance held.writer .cut := by
    rw [prior]
    exact (congrArg (fun w : Reservation 2 12 => w.writer) r.gates.secondWindow).trans after
  have cut := SecondFlush.locked held (by rw [prior] <;> rfl)
  exact ⟨cut.1, next, by rw [next] <;> exact cut.2.1, by rw [next] <;> exact cut.2.2⟩

end

end RTDB.System.Multi.SecondObservation
