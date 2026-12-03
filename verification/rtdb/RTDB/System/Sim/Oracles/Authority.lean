import RTDB.Core.History
import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

open RTDB.Core (Cut Epoch)

structure SealedWriter where
  epoch : Epoch
  cover : Cut
  sealedAt : Nat

structure CommittedBatch where
  epoch : Epoch
  cut : Cut
  durableAt : Nat
  appliedAt : Option Nat

structure WriterHandoff where
  epoch : Epoch
  cover : Cut
  repliedAt : Nat

structure AuthorityObservations where
  writers : List SealedWriter
  batches : List CommittedBatch
  handoffs : List WriterHandoff

private def governingEpoch (writers : List SealedWriter) (batch : CommittedBatch) : Option Epoch :=
  writers.foldl (fun highest writer =>
    if writer.cover.incarnation = batch.cut.incarnation ∧ writer.cover.through < batch.cut.through ∧
        writer.sealedAt < batch.durableAt ∧ highest.all (fun epoch => decide (epoch < writer.epoch)) then
      some writer.epoch
    else highest) none

private def handoffRespected (batch : CommittedBatch) (handoff : WriterHandoff) : Prop :=
  match batch.appliedAt with
  | none => True
  | some applied => handoff.cover.incarnation = batch.cut.incarnation →
      handoff.cover.through < batch.cut.through → handoff.repliedAt < applied → handoff.epoch ≤ batch.epoch

private instance (batch : CommittedBatch) (handoff : WriterHandoff) : Decidable (handoffRespected batch handoff) := by
  unfold handoffRespected
  cases batch.appliedAt <;> infer_instance

def authority : Oracle AuthorityObservations where
  name := .authority
  Holds := fun trace => ∀ batch ∈ trace.batches,
    governingEpoch trace.writers batch = some batch.epoch ∧
    ∀ handoff ∈ trace.handoffs, handoffRespected batch handoff
  check := fun trace => trace.batches.all fun batch =>
    decide (governingEpoch trace.writers batch = some batch.epoch) &&
    trace.handoffs.all (fun handoff => decide (handoffRespected batch handoff))
  decides := by
    intro trace
    simp only [List.all_eq_true, Bool.and_eq_true, decide_eq_true_eq]
  antecedent := fun trace => !trace.batches.isEmpty

private def cut (through : Nat) : Cut := ⟨⟨Vector.replicate 32 1⟩, through⟩
private def oldWriter : SealedWriter := ⟨7, cut 0, 1⟩
private def newWriter : SealedWriter := ⟨8, cut 5, 6⟩
private def newReply : WriterHandoff := ⟨8, cut 5, 7⟩

example : authority.check ⟨[oldWriter, newWriter], [⟨7, cut 5, 4, some 8⟩], [newReply]⟩ = true := by decide

example : authority.check ⟨[oldWriter, newWriter], [⟨8, cut 6, 8, some 9⟩], [newReply]⟩ = true := by decide

theorem stale_epoch_commit_rejected : authority.check
    ⟨[oldWriter, newWriter], [⟨7, cut 6, 8, some 9⟩], []⟩ = false := by decide

theorem stale_application_after_handoff_rejected : authority.check
    ⟨[oldWriter], [⟨7, cut 6, 4, some 8⟩], [newReply]⟩ = false := by decide

end RTDB.System.Sim
