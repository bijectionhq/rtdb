import RTDB.System.Multi.ClaimOrigin
import RTDB.System.Multi.WriterOpening
import RTDB.System.Multi.Restart
import RTDB.Writer.SuspensionKind
import RTDB.Due.Report

set_option autoImplicit false

namespace RTDB.System.Multi.WriterOpening

open _root_.Logkeeper
open Core.Resolve RecoveredImage
open Writer.SeatRoll (Phase occupancy)
open Writer.SuspensionKind (Admission admits)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {V A E : Type}

-- The retained reader consumes returned records and authenticated packet spans.
-- Neither the keeper state nor the history function is an argument.
def loadBirth (src : Source (Packet V) V A)
    (spans : List (_root_.Logkeeper.Ideal.BatchSeal (List (Packet V))))
    (records : List (Packet V)) : Option (Material × Directory A) := do
  let bytes ← _root_.Logkeeper.RecoveredPrefix.select 6 spans records
  resumePage src.basis src.openFrame src.codec (RecoveredImage.advance src) linkedA 0 6
    (src.birth, directory (Retained.project [])) bytes

theorem loaded (row : Nat → Packet V) (src : Source (Packet V) V A)
    {frames : List (Core.Framed V)} {items : Chunk V A} {m : Material}
    (read : pageFrames src.basis src.openFrame 0 (HistoryA.birthPage row).records = some frames)
    (links : linkedA 0 frames = true) (parsed : frames.mapM (src.codec.read src.basis) = some items)
    (folded : materialize src [items] = some m) :
    loadBirth src (HistoryA.packets row) (RecoveredA.retained row).records =
      some (m, (events [items]).foldl Directory.step (directory (Retained.project []))) := by
  change loadBirth src (HistoryA.packets row) (HistoryA.birthPage row).records = _
  unfold loadBirth
  rw [(RecoveredA.recoverSix row).1]
  change resumePage src.basis src.openFrame src.codec (RecoveredImage.advance src) linkedA 0 6
    (src.birth, directory (Retained.project [])) (HistoryA.birthPage row).records = _
  rw [resumePage_replay src linkedA 0 6 _ (HistoryA.birthPage row).records rfl read links parsed]
  unfold replay
  unfold materialize at folded
  rw [folded] <;> rfl

open Multi.Record.ExampleA in
theorem loadedExample :
    let src := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
    let row := Multi.Record.ExampleA.row
    loadBirth src (HistoryA.packets row) (RecoveredA.retained row).records =
      some (emptyMaterial, (events [front Command ++ back Command]).foldl Directory.step
        (directory (Retained.project []))) := by
  intro src row
  exact loaded row src (frames := beforeFrames ++ afterFrames)
    (items := front Command ++ back Command) rfl rfl rfl rfl

abbrev Reporter (E : Type) := Due.Report.Position → Due.Report.DueSet → Except E Unit

/-- The caller has completed open_writer, including its continuing boundary.
These are the two fallible calls in open_writer_with_grant. A report failure
unseats locally even if the best-effort remote withdrawal fails.
The due input is obtained after holding closure, only for a configured reporter. -/
def postOpen (epoch through : Nat) (closure : Except E RecoveredImage.Ledger)
    (reporter : Option (Reporter E)) (sample : RecoveredImage.Ledger → Except E Due.Report.Input) :
    Phase :=
  match closure with
  | .error _ => .unseated
  | .ok ledger =>
    match reporter with
    | none => .serving epoch
    | some send =>
      match sample ledger with
      | .error _ => .unseated
      | .ok input =>
        match send ⟨epoch, .sealed through⟩ (Due.Report.derive input .serving) with
        | .error _ => .unseated
        | .ok _ => .serving epoch

/-- Sufficient local conditions for an ordinary request, scoped to this
epoch. This is separate from the authorization of the application request. -/
def ordinary (phase : Phase) (grant : Admission) (retired epoch : Nat) : Bool :=
  decide (phase = .serving epoch ∧ retired < epoch) && admits grant .write

/-- The predecessor's scope is stale even when it was serving and no
epoch has been retired. A bare Serving value carries no owner identity. -/
theorem oldGrant {turn : Compose.SuccessorClaim.Turn} {S T epoch old : Nat}
    (observed : Compose.SuccessorClaim.Observed turn S T epoch)
    (previous : old ≤ turn.live.record.version) (retired : Nat) :
    ordinary (.serving old) .serving retired epoch = false ∧
    ordinary (.serving epoch) .serving retired old = false ∧
    ordinary (.serving epoch) .serving epoch epoch = false := by
  have earlier : old < epoch := observed.version ▸ Nat.lt_succ_of_le previous
  simp [ordinary, Nat.ne_of_lt earlier, Nat.ne_of_gt earlier]

theorem postFailure (epoch through retired : Nat) (ledger : RecoveredImage.Ledger)
    (send : Reporter E) (sample : RecoveredImage.Ledger → Except E Due.Report.Input)
    (input : Due.Report.Input) (err : E)
    (sampled : sample ledger = .ok input)
    (failed : send ⟨epoch, .sealed through⟩ (Due.Report.derive input .serving) = .error err) :
    postOpen epoch through (.error err) (some send) sample = .unseated ∧
    postOpen epoch through (.ok ledger) (some send) (fun _ => .error err) = .unseated ∧
    postOpen epoch through (.ok ledger) (some send) sample = .unseated ∧
    (occupancy (postOpen epoch through (.ok ledger) (some send) sample)).releases epoch = true ∧
    ordinary (postOpen epoch through (.ok ledger) (some send) sample) .serving retired epoch = false := by
  simp [postOpen, sampled, failed, occupancy, Writer.SeatRoll.Occupancy.releases, ordinary]

theorem movedHead (sent seen : HeadAnnex.Record Nat)
    (routed : Nat → Nat → Option Compose.Request)
    (state : _root_.Logkeeper.Ideal.Sys Nat Nat V Nat) (moved : seen.head ≠ 2) :
    let core : WriterLifecycle.Core (Nat × Nat) := ⟨.live (2, 2), false⟩
    HotPublication.lease sent.version core seen = none ∧
    Compose.SuccessorClaim.replyAt state routed (HotPublication.lease sent.version core seen) = none ∧
    HotPublication.lease sent.version (WriterLifecycle.release core) sent = none := by
  obtain ⟨_, refused, released, _⟩ := HotPublication.withdrawn sent seen 2 [] moved
  exact ⟨refused, by rw [refused] <;> rfl, released⟩

/-- Establish discharge from committed member resolutions. The mark and
the opened version bound different reads. Neither bound alone suffices. -/
theorem closed (db version : Nat) (ledger : RecoveredImage.Ledger) (debts : List Closure)
    (paid : ∀ d ∈ debts, ∃ e ∈ ledger.entries, e.member = db ∧ e.version ≤ version ∧
      (∃ mark, ledger.marked db = some mark ∧ e.version ≤ mark) ∧
      (d.issuer, d.position) ∈ e.resolves) :
    outstanding db version ledger debts = [] := by
  cases eq : outstanding db version ledger debts with
  | nil => rfl
  | cons d rest =>
    have member : d ∈ outstanding db version ledger debts := by rw [eq]; exact List.mem_cons_self
    have owed : d ∈ debts := (List.mem_filter.mp member).1
    exact False.elim ((discharge (db := db) (through := version) (ledger := ledger) owed).mpr
      (paid d owed) member)

/-- Identical resolution bytes and opening position. A local ledger read
that stops before the resolution still leaves the inherited job due. -/
theorem markedResolution (d : Closure) :
    let entry : Resolution := ⟨1, 46, [(d.issuer, d.position)]⟩
    let ledger := fun mark => (⟨fun _ => some mark, [entry]⟩ : RecoveredImage.Ledger)
    outstanding 1 47 (ledger 45) [d] = [d] ∧
    outstanding 1 47 (ledger 46) [d] = [] ∧
    outstanding 1 45 (ledger 46) [d] = [d] := by
  intro entry ledger
  refine ⟨rfl, closed _ _ _ _ ?_, rfl⟩
  intro debt mem
  obtain rfl := List.mem_singleton.mp mem
  exact ⟨entry, List.mem_cons_self, rfl, show 46 ≤ 47 by decide, ⟨46, rfl, Nat.le_refl _⟩, List.mem_cons_self⟩

/-- The fresh hot schedule with no extra records during closure.
The lease is the very observation routed to the claiming boot. The first
control advances physical position to seven and imported version to 47.
The grant and delivery of the post-open calls are environment inputs.
No claim about the native bytes of the control follows from its position. -/
theorem openSeated (row : Nat → Packet V) (boundary : Core.Framed V)
    (src : Source (Packet V) V A) (basis : src.basis = HistoryA.basis)
    {frames : List (Core.Framed V)} {items : Chunk V A} {m : Material}
    (read : pageFrames src.basis src.openFrame 0 (HistoryA.birthPage row).records = some frames)
    (links : linkedA 0 frames = true) (parsed : frames.mapM (src.codec.read src.basis) = some items)
    (folded : materialize src [items] = some m)
    (scope : Nat → Compose.DatabaseId) {backend : Compose.Backend V} (s : Compose.State backend)
    {apps : Compose.DatabaseId → Compose.Database.Replica}
    (prior : (backend.journal s.log (scope src.db)).view.history = (HistoryA.birthPage row).records)
    (live : s.nodes 0 = .running 2 apps) (follower : (apps (scope src.db)).writer = ⟨.follower, 1, 6⟩)
    (allocator : s.nextProposal = 1)
    (turn : Compose.SuccessorClaim.Turn) (delivery : Compose.SuccessorClaim.Delivery)
    (observed : Compose.SuccessorClaim.Observed turn 1 2 2)
    (delivered : delivery (scope src.db) 2 2 turn.nonce = some 1)
    (reserved : Nat) (room : reserved ≤ 47)
    (ledger : RecoveredImage.Ledger) (family : List Closure)
    (paid : ∀ d ∈ m.owed ++ family, ∃ e ∈ ledger.entries, e.member = src.db ∧ e.version ≤ 47 ∧
      (∃ mark, ledger.marked src.db = some mark ∧ e.version ≤ mark) ∧
      (d.issuer, d.position) ∈ e.resolves)
    (closure : Except E RecoveredImage.Ledger) (held : closure = .ok ledger)
    (send : Reporter E) (sample : RecoveredImage.Ledger → Except E Due.Report.Input)
    (input : Due.Report.Input) (sampled : sample ledger = .ok input)
    (reported : send ⟨2, .sealed 7⟩ (Due.Report.derive input .serving) = .ok ())
    (retired : Nat) (fresh : retired < 2) :
    Compose.Next s (.replica (scope src.db) 0 (.claim .none none))
      (s.applyCommand (scope src.db) ⟨0, 2⟩ apps (.claim .none none)) ∧
    Compose.SuccessorClaim.Won (SuccessorRun.takeover row) turn delivery
      (Compose.emitted s (.replica (scope src.db) 0 (.claim .none none)))
      2 2 2 (scope src.db) ⟨0, 2⟩ .none 2 6 1 ∧
    loadBirth src (HistoryA.packets row) (RecoveredA.retained row).records =
      some (m, (events [items]).foldl Directory.step (directory (Retained.project []))) ∧
    _root_.Logkeeper.Ideal.Steps HistoryA.hash [] (SuccessorRun.takeover row)
      (SuccessorRun.atBoundary row (some boundary)) ∧
    (SuccessorRun.atBoundary row (some boundary)).wlen 2 = 7 ∧
    src.basis.resume 7 reserved = some (47, 8) ∧
    outstanding src.db 47 ledger (m.owed ++ family) = [] ∧
    ordinary (postOpen 2 7 closure (some send) sample) .serving retired 2 = true ∧
    ordinary (postOpen 2 7 closure (some send) sample) .suspended retired 2 = false := by
  obtain ⟨_, action, _, _, won⟩ :=
    SuccessorRun.replacement_claim (s := s) row (scope src.db) prior live follower allocator
      turn delivery observed delivered
  refine ⟨action, won, loaded row src read links parsed folded,
    SuccessorRun.boundary_steps row (some boundary), rfl, ?_, closed _ _ _ _ paid, ?_, ?_⟩
  · rw [basis]
    exact (StreamBasis.boundary_grant reserved).1.mpr room
  · simp [postOpen, held, sampled, reported, ordinary, fresh, admits]
  · simp [ordinary, admits]

/-- Use the opening result at the writer window. Agreement of the two seat
projections is explicit. Clearing the covered decision cannot settle a
different pending key, even with the correct grant and applied cursor. -/
theorem settleWindow {K B : Type} [DecidableEq K]
    (w : Schedule.W) (window : Writer.Window.State K B)
    (key : K) (receipt : Writer.Window.Receipt B)
    (phase : Phase) (grant : Admission) (retired : Nat)
    (permission : ordinary phase grant retired 2 = true)
    (same : w.seatPhase 2 = phase) (boundary : w.rs.lsn = 7)
    (cursor : window.position = 8) (pending : window.staged key = some receipt) :
    ¬ Schedule.HeldPrefix w window 2 2 2 7 (some 2) ∧
    (Schedule.HeldPrefix w (Writer.Window.acknowledge window key) 2 2 2 7 (some 2) ↔
      ∀ k, k ≠ key → window.staged k = none) := by
  unfold ordinary at permission
  have serving : phase = .serving 2 := (of_decide_eq_true (Bool.and_eq_true_iff.mp permission).1).1
  have cleared := Schedule.settled_decision_prefix w window 2 key receipt
    (Schedule.seatPhase_serving (same.trans serving)) (by rw [boundary, cursor]) pending
  rw [boundary] at cleared
  exact cleared

end

end RTDB.System.Multi.WriterOpening
