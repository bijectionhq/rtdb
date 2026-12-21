import RTDB.System.Multi.ServingReservation

set_option autoImplicit false

namespace RTDB.System.Multi.ServingAuthority

open Core.Resolve RecoveredImage
open WriterOpening (postOpen Reporter)
open Compose (DatabaseId)
open _root_.Logkeeper.Ideal (Sys)

variable {V R E : Type} {backend : Compose.Backend V}

/-- Finite boot-three specialization for the claim returned by ThirdTenure.
The grant is observed on the replacement revision of this very seal. The
deployment path from the claim to the ready state, material selection and
the application request's authorization are separate obligations. -/
theorem successor {keeper : Sys Nat Nat R Nat} {turn : Compose.SuccessorClaim.Turn}
    {delivery : Compose.SuccessorClaim.Delivery} {calls : List Compose.Request}
    {db : DatabaseId} {proposal : Nat} {s : Compose.State backend}
    {apps : DatabaseId → Compose.Database.Replica}
    (won : Compose.SuccessorClaim.Won keeper turn delivery calls 3 3 3 db ⟨0, 3⟩ .none 3 15 proposal)
    (ready : Compose.ControlEmission.Ready s db ⟨0, 3⟩ apps 3 15 proposal)
    (head : (backend.journal s.log db).view.head = 16)
    (f : Core.Framed V) (position : f.pos = 17)
    (reserved : Nat) (room : reserved ≤ 56)
    (member : Nat) (scope : Nat → DatabaseId) («scoped» : scope member = db)
    (material : Material) (family : List Closure) (ledger : RecoveredImage.Ledger)
    (bound : ∀ mark, ledger.marked member = some mark → mark ≤ 56)
    (entries : ∀ d ∈ material.owed ++ family, ∃ e ∈ ledger.entries, e.member = member ∧
      (∃ mark, ledger.marked member = some mark ∧ e.version ≤ mark) ∧
      (d.issuer, d.position) ∈ e.resolves)
    (hold : Except E RecoveredImage.Ledger) (held : hold = .ok ledger)
    (send : Reporter E) (sample : RecoveredImage.Ledger → Except E Due.Report.Input)
    (input : Due.Report.Input) (sampled : sample ledger = .ok input)
    (reported : send ⟨3, .sealed 16⟩ (Due.Report.derive input .serving) = .ok ())
    (x : Samples) (retired : Nat) (fresh : retired < 3)
    (issued : x.grants 17 (scope member) ⟨0, 3⟩ (turn.candidate 3).replacement.version =
      grant (.live (.serving retired) none) .serving)
    (applied : (x.occupant 17 db ⟨0, 3⟩ 3).rs.lsn = 16)
    (same : (x.occupant 17 db ⟨0, 3⟩ 3).seatPhase 3 = postOpen 3 16 hold (some send) sample) :
    outstanding member 56 ledger (material.owed ++ family) = [] ∧
    permits HistoryA.basis 3 16 reserved 56 f.pos hold (some send) sample
      (x.grants f.pos db ⟨0, 3⟩ 3) ∧
    f.pos = (x.occupant f.pos db ⟨0, 3⟩ 3).rs.lsn + 1 ∧
    (∃ l, s.store.ledgers db = some l ∧ Reclaim.Installed l.image 3) ∧
    (∃ g, x.grants f.pos db ⟨0, 3⟩ 3 = some g ∧
      WriterOpening.ordinary ((x.occupant f.pos db ⟨0, 3⟩ 3).seatPhase 3)
        g.admission g.retired 3 = true) ∧
    Compose.emitted s (.replica db 0 (.submit 16 f.stored.digest)) =
      [Compose.SuccessorAppend.request db ⟨0, 3⟩ 3 16 proposal f] := by
  rw [«scoped», won.version] at issued
  have eligible := (eligible_iff _ _ issued).mpr ⟨rfl, fresh⟩
  have phase : postOpen 3 16 hold (some send) sample = .serving 3 := by
    simp [postOpen, held, sampled, reported]
  obtain ⟨installed, ordinary⟩ := admitted ready (x.occupant 17 db ⟨0, 3⟩ 3) (same.trans phase) eligible
  have resume : HistoryA.basis.resume 16 reserved = some (56, 17) :=
    (StreamBasis.contiguous_grant HistoryA.basis 16 reserved).mpr ⟨room, by decide⟩
  rw [position]
  refine ⟨WriterOpening.closed _ _ _ _ ?_, permits_iff.mpr ⟨resume, phase, eligible⟩,
    congrArg Nat.succ applied.symm, installed, ordinary, ?_⟩
  · intro d owed
    obtain ⟨e, found, localMember, ⟨mark, seen, through⟩, resolves⟩ := entries d owed
    exact ⟨e, found, localMember, Nat.le_trans through (bound mark seen), ⟨mark, seen, through⟩, resolves⟩
  · simpa only [head] using (ready.emit f (by rw [head]; decide)).2

end RTDB.System.Multi.ServingAuthority
