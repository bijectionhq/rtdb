import RTDB.System.Multi.ServingReservation
import RTDB.System.Multi.FrozenPredecessor

set_option autoImplicit false

namespace RTDB.System.Multi.ServingAuthority

open Core.Resolve RecoveredImage
open WriterOpening (postOpen Reporter)
open Compose (DatabaseId SessionId)
open Compose.SuccessorClaim (Won Turn)
open _root_.Logkeeper.Ideal (Sys)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {V A E : Type} {backend : Compose.Backend V}

/-- One actual append and its claim in one deployment. The issuer, scope
and epoch used for lookup are recovered by proposal uniqueness. A new boot
must supply a new observation, even if it runs on the same node. -/
theorem currentIssuer {W R X : Type} [DecidableEq W] {keeper : Sys Nat W R X}
    {turn : Turn} {delivery : Compose.SuccessorClaim.Delivery}
    {segment key epoch cover proposal claimTime sendTime pos e : Nat}
    {writer : W} {db target : DatabaseId} {id issuer : SessionId}
    {guard : Writer.Guard} {digest : Core.Digest}
    (run : Compose.Run (Compose.machine backend))
    (won : Won keeper turn delivery (Compose.emitted (run.state claimTime) (run.action claimTime))
      segment key writer db id guard epoch cover proposal)
    (sent : Compose.Request.mk target issuer (.append e pos proposal digest) ∈
      Compose.emitted (run.state sendTime) (run.action sendTime))
    (current : Current) (w : Schedule.W)
    (held : w.seatPhase epoch = .serving epoch)
    (eligible : Eligible current db id epoch) :
    claimTime < sendTime ∧ target = db ∧ issuer = id ∧ e = epoch ∧
    ∃ g, current target issuer e = some g ∧
      WriterOpening.ordinary (w.seatPhase e) g.admission g.retired e = true := by
  obtain ⟨before, scope, session, same⟩ :=
    Compose.SuccessorClaim.Won.append_origin run won sent
  refine ⟨before, scope, session, same, ?_⟩
  rw [scope, session, same, held]
  exact eligible.ordinary

/-- External correspondence at the selected sends. At nine the occupant is
the writer obtained by applying B. Later observations need their own tips.
A cached grant alone supplies neither the current phase nor those tips. -/
structure Continuation (x : Samples) (db : DatabaseId) : Prop where
  first : x.occupant 9 db ⟨0, 2⟩ 2 = FrozenPredecessor.writer
  retained : ∀ n, n < 7 → x.grants (9 + n) db ⟨0, 2⟩ 2 = x.grants 8 db ⟨0, 2⟩ 2
  phase : ∀ n, 0 < n → n < 7 →
    (x.occupant (9 + n) db ⟨0, 2⟩ 2).phase = (x.occupant 9 db ⟨0, 2⟩ 2).phase
  applied : ∀ n, 0 < n → n < 7 → (x.occupant (9 + n) db ⟨0, 2⟩ 2).rs.lsn = 8 + n

theorem Continuation.through {x : Samples} {db : DatabaseId}
    (c : Continuation x db) (eligible : Eligible (x.grants 8) db ⟨0, 2⟩ 2) :
    Through x db := by
  intro n inside
  refine ⟨?_, ?_, ?_⟩
  · unfold Eligible
    rw [c.retained n inside]
    exact eligible
  · cases n with
    | zero => rw [Nat.add_zero, c.first]; exact FrozenPredecessor.writer_serving
    | succ k =>
      rw [c.phase _ (Nat.zero_lt_succ k) inside, c.first]
      exact FrozenPredecessor.writer_serving
  · cases n with
    | zero => rw [Nat.add_zero, c.first]; exact FrozenPredecessor.writer_tip
    | succ k => exact c.applied _ (Nat.zero_lt_succ k) inside

/-- Before and after applying B the phase is identical. The second sample
cannot justify B's original slot even though it can reserve the first file. -/
theorem advancedWriter :
    FrozenPredecessor.opened.seatPhase 2 = FrozenPredecessor.writer.seatPhase 2 ∧
    FrozenPredecessor.opened.rs.lsn + 1 = 8 ∧
    FrozenPredecessor.writer.rs.lsn + 1 ≠ 8 ∧
    FrozenPredecessor.writer.rs.lsn + 1 = 9 := by
  exact ⟨rfl, rfl, by rw [FrozenPredecessor.writer_tip]; decide, rfl⟩

/-- Configured-report branch. The selected material has no inherited local
work, but the family list is arbitrary. A marked payment at this opening
also clears that debt through B on the same ledger sample. -/
theorem opening (row : Nat → Packet V) (boundary : Core.Framed V)
    (src : Source (Packet V) V A) (basis : src.basis = HistoryA.basis) (member : src.db = 1)
    {frames : List (Core.Framed V)} {items : Chunk V A}
    (read : pageFrames src.basis src.openFrame 0 (HistoryA.birthPage row).records = some frames)
    (links : linkedA 0 frames = true) (parsed : frames.mapM (src.codec.read src.basis) = some items)
    (folded : materialize src [items] = some emptyMaterial)
    (scope : Nat → DatabaseId) (s : Compose.State backend)
    {apps : DatabaseId → Compose.Database.Replica}
    (prior : (backend.journal s.log (scope src.db)).view.history = (HistoryA.birthPage row).records)
    (live : s.nodes 0 = .running 2 apps) (follower : (apps (scope src.db)).writer = ⟨.follower, 1, 6⟩)
    (allocator : s.nextProposal = 1)
    (turn : Turn) (delivery : Compose.SuccessorClaim.Delivery)
    (observed : Compose.SuccessorClaim.Observed turn 1 2 2)
    (delivered : delivery (scope src.db) 2 2 turn.nonce = some 1)
    (reserved : Nat) (room : reserved ≤ 47)
    (ledger : RecoveredImage.Ledger) (family : List Closure)
    (bounded : ∀ mark, ledger.marked 1 = some mark → mark ≤ 47)
    (entries : ∀ d ∈ family, ∃ e ∈ ledger.entries, e.member = 1 ∧
      (∃ mark, ledger.marked 1 = some mark ∧ e.version ≤ mark) ∧
      (d.issuer, d.position) ∈ e.resolves)
    (hold : Except E RecoveredImage.Ledger) (held : hold = .ok ledger)
    (send : Reporter E) (sample : RecoveredImage.Ledger → Except E Due.Report.Input)
    (input : Due.Report.Input) (sampled : sample ledger = .ok input)
    (reported : send ⟨2, .sealed 7⟩ (Due.Report.derive input .serving) = .ok ())
    (stored : Due.Report.DueSet) (x : Samples) (retired : Nat) (fresh : retired < 2)
    (issued : x.grants 8 (scope src.db) ⟨0, 2⟩ 2 = grant (.live (.serving retired) none) .serving)
    (atBoundary : (x.occupant 8 (scope src.db) ⟨0, 2⟩ 2).rs.lsn = 7)
    (occupant : (x.occupant 8 (scope src.db) ⟨0, 2⟩ 2).seatPhase 2 =
      postOpen 2 7 hold (some send) sample) :
    Won (SuccessorRun.takeover row) turn delivery
      (Compose.emitted s (.replica (scope src.db) 0 (.claim .none none)))
      2 2 2 (scope src.db) ⟨0, 2⟩ .none 2 6 1 ∧
    WriterOpening.loadBirth src (HistoryA.packets row) (RecoveredA.retained row).records =
      some (emptyMaterial, (events [items]).foldl Directory.step (directory (Retained.project []))) ∧
    _root_.Logkeeper.Ideal.Steps HistoryA.hash [] (SuccessorRun.takeover row)
      (SuccessorRun.atBoundary row (some boundary)) ∧
    outstanding src.db 47 ledger (emptyMaterial.owed ++ family) = [] ∧
    outstanding src.db 48 ledger (emptyMaterial.owed ++ family) = [] ∧
    Due.Report.applyReport (some (⟨2, .sealed 8⟩, stored)) ⟨2, .sealed 7⟩
      (Due.Report.derive input .serving) = (⟨2, .sealed 8⟩, stored) ∧
    permits src.basis 2 7 reserved 47 8 hold (some send) sample
      (x.grants 8 (scope src.db) ⟨0, 2⟩ 2) ∧
    (x.occupant 8 (scope src.db) ⟨0, 2⟩ 2).rs.lsn + 1 = 8 ∧
    (x.occupant 8 (scope src.db) ⟨0, 2⟩ 2).seatPhase 2 = .serving 2 ∧
    Eligible (x.grants 8) (scope src.db) ⟨0, 2⟩ 2 := by
  have phase : postOpen 2 7 hold (some send) sample = .serving 2 := by
    simp [postOpen, held, sampled, reported]
  have same : FrozenPredecessor.writer.seatPhase 2 = postOpen 2 7 hold (some send) sample := by
    rw [phase]
    simp [Schedule.W.seatPhase, FrozenPredecessor.writer_serving]
  obtain ⟨resolved, afterB, _, newer, _⟩ := FlushSettlement.opening FrozenPredecessor.writer
    FrozenPredecessor.writer_tip ledger family bounded entries hold held send sample input
      sampled reported same stored
  have paid := (FlushSettlement.capture ledger family bounded).mp resolved
  obtain ⟨_, won, loaded, steps, _, resume, clear, _, _⟩ :=
    WriterOpening.openSeated row boundary src basis read links parsed folded scope s prior live
      follower allocator turn delivery observed delivered reserved room ledger family
      (by rw [member]; exact paid) hold held send sample input sampled reported retired fresh
  have eligible := (eligible_iff _ _ issued).mpr ⟨rfl, fresh⟩
  refine ⟨won, loaded, steps, clear, ?_, newer, permits_iff.mpr ⟨resume, phase, eligible⟩,
    congrArg Nat.succ atBoundary, occupant.trans phase, eligible⟩
  rw [member]
  exact afterB

/-- Use the opening at the actual ordinary submit. The same argument applies
after another boot with its own claim, opening cut, grant and report. The
run labels name the two commands, without assuming that either was sent. -/
theorem submit {W R X : Type} [DecidableEq W] {keeper : Sys Nat W R X}
    {turn : Turn} {delivery : Compose.SuccessorClaim.Delivery}
    {segment key epoch cover proposal claimTime sendTime reserved version : Nat}
    {writer : W} {db : DatabaseId} {id : SessionId} {guard : Writer.Guard}
    {apps : DatabaseId → Compose.Database.Replica}
    {basis : StreamBasis} {hold : Except E RecoveredImage.Ledger}
    {reporter : Option (Reporter E)} {sample : RecoveredImage.Ledger → Except E Due.Report.Input}
    (run : Compose.Run (Compose.machine backend))
    (won : Won keeper turn delivery (Compose.emitted (run.state claimTime) (run.action claimTime))
      segment key writer db id guard epoch cover proposal)
    (ready : Compose.ControlEmission.Ready (run.state sendTime) db id apps epoch cover proposal)
    (f : Core.Framed V) (tip : Nat)
    (head : (backend.journal (run.state sendTime).log db).view.head = tip)
    (room : tip < 2 ^ 64 - 1) (position : f.pos = tip + 1)
    (label : run.action sendTime = .replica db id.node (.submit tip f.stored.digest))
    (x : Samples)
    (applied : (x.occupant f.pos db id epoch).rs.lsn = tip)
    (same : (x.occupant f.pos db id epoch).seatPhase epoch =
      postOpen epoch tip hold reporter sample)
    (permission : permits basis epoch tip reserved version f.pos hold reporter sample
      (x.grants f.pos db id epoch)) :
    claimTime < sendTime ∧
    f.pos = (x.occupant f.pos db id epoch).rs.lsn + 1 ∧
    (∃ ledger, (run.state sendTime).store.ledgers db = some ledger ∧
      Reclaim.Installed ledger.image epoch) ∧
    Compose.emitted (run.state sendTime) (run.action sendTime) =
      [Compose.SuccessorAppend.request db id epoch tip proposal f] ∧
    ∃ g, x.grants f.pos db id epoch = some g ∧
      WriterOpening.ordinary ((x.occupant f.pos db id epoch).seatPhase epoch)
        g.admission g.retired epoch = true := by
  obtain ⟨_, phase, eligible⟩ := permits_iff.mp permission
  have emission : Compose.emitted (run.state sendTime) (run.action sendTime) =
      [Compose.SuccessorAppend.request db id epoch tip proposal f] := by
    rw [label]
    simpa only [head] using (ready.emit f (by rw [head]; exact room)).2
  have sent : Compose.Request.mk db id (.append epoch f.pos proposal f.stored.digest) ∈
      Compose.emitted (run.state sendTime) (run.action sendTime) := by
    rw [emission, position]
    exact List.mem_cons_self
  obtain ⟨before, _, _, _, ordinary⟩ :=
    currentIssuer run won sent (x.grants f.pos) _ (same.trans phase) eligible
  exact ⟨before, position.trans (congrArg Nat.succ applied.symm), ready.active, emission, ordinary⟩

end

end RTDB.System.Multi.ServingAuthority
