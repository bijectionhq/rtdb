import Logkeeper.HotPublication
import Logkeeper.Ideal.Export
import RTDB.System.Compose.Provenance

set_option autoImplicit false

namespace RTDB.System.Compose.SuccessorClaim

open _root_.Logkeeper
open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure export_ideal_faithful)

variable {W R X D : Type} {H : D → R → D} {d0 : D}
  {t : Sys Nat W R X} {S T E epoch p : Nat} {writer : W}
  {db : DatabaseId} {id : SessionId} {guard : Writer.Guard}

/-- One authenticated register scope. The route associates the installed segment
and capability with the request that initiated it. Genesis alone has no boot,
proposal or guard. The seat comes from the readback, not a scan of the head. -/
def replyAt [DecidableEq W] (state : Sys Nat W R X) (routed : Nat → W → Option Request)
    (seat : Option ((Nat × W) × Nat)) :
    Option (DatabaseId × SessionId × Writer.Guard × Database.Observation) := do
  let ((segment, owner), observedEpoch) ← seat
  let g ← state.gen segment
  let req ← routed segment owner
  match req.kind with
  | .claim requested policy ticket =>
    if g.writer = owner ∧ requested = observedEpoch then
      some (req.database, req.issuer, policy, .claimed observedEpoch (g.base - 1) ticket)
    else none
  | .append .. | .head .. => none

variable {routed : Nat → W → Option Request}

theorem project [DecidableEq W] (opened : HotPublication.Opened H d0 t S T E epoch writer)
    (bound : routed T writer = some ⟨db, id, .claim epoch guard p⟩) :
    replyAt t routed (some ((T, writer), epoch)) = some (db, id, guard, .claimed epoch E p) := by
  obtain ⟨g, gen, own, base⟩ := opened.genesis
  simp [replyAt, gen, own, base, bound]

theorem seated_reply [DecidableEq W] (opened : HotPublication.Opened H d0 t S T E epoch writer)
    (bound : routed T writer = some ⟨db, id, .claim epoch guard p⟩) :
    ∃ (sent : HeadAnnex.Record Nat) (core : WriterLifecycle.Core (Nat × W)),
      HotPublication.lease sent.version core sent = some ((T, writer), epoch) ∧
      replyAt t routed (HotPublication.lease sent.version core sent) =
        some (db, id, guard, .claimed epoch E p) := by
  obtain ⟨_, sent, core, _, _, _, _, leased⟩ := opened.seated
  exact ⟨sent, core, leased, by rw [leased]; exact project opened bound⟩

/-- Connect an actual command turn to both projections. The keeper export
names the genesis writer's key. Only the routed reply names the Compose boot.
The caller supplies the authenticated association between those two domains. -/
theorem refine_issued [DecidableEq W] {V : Type} {backend : Backend V}
    {s : State backend} {action : Action backend}
    (opened : HotPublication.Opened H d0 t S T E epoch writer)
    (inj : ChainInjective H) (reach : Reachable H d0 t)
    (wf : WriterFaithfulTenure t) (opener : wf.opener epoch = some T)
    (issued : emitted s action = [⟨db, id, .claim epoch guard p⟩])
    (binding : routed T writer = (emitted s action).head?) :
    (export_ideal_faithful inj reach wf _root_.id).claimed ⟨wf.writerKey writer, epoch, E⟩ ∧
      ∃ (prior : HeadAnnex.Observation Nat) (sent : HeadAnnex.Record Nat)
          (core : WriterLifecycle.Core (Nat × W)),
        prior.record.head = S ∧ prior.record.version + 1 = epoch ∧
        HeadAnnex.comparePut prior (HeadAnnex.sealCandidate prior T (prior.record.nonce + 1) true) =
          some sent ∧
        WriterLifecycle.start (some (T, writer)) (HotPublication.judge sent sent) = some core ∧
        HotPublication.lease sent.version core sent = some ((T, writer), epoch) ∧
        replyAt t routed (HotPublication.lease sent.version core sent) =
          some (db, id, guard, .claimed epoch E p) := by
  rw [issued] at binding
  obtain ⟨prior, sent, core, head, version, put, started, leased⟩ := opened.seated
  refine ⟨?_, prior, sent, core, head, version, put, started, leased, ?_⟩
  · obtain ⟨g, gen, own, base⟩ := opened.genesis
    obtain ⟨time, installed⟩ := opened.installed
    refine ⟨T, g, opener, ?_, gen, ?_⟩
    · exact (wf.ownerMatchesGenesis T time g installed gen).trans (congrArg wf.writerKey own)
    · change E = g.base - 1
      simp [base]
  · rw [leased]
    exact project opened binding

theorem no_seat_no_reply [DecidableEq W] (state : Sys Nat W R X)
    (calls : Nat → W → Option Request) : replyAt state calls none = none := rfl

theorem reply_unique [DecidableEq W] (opened : HotPublication.Opened H d0 t S T E epoch writer)
    (bound : routed T writer = some ⟨db, id, .claim epoch guard p⟩)
    {otherDb : DatabaseId} {other : SessionId} {policy : Writer.Guard} {e cover q : Nat}
    (reply : replyAt t routed (some ((T, writer), epoch)) =
      some (otherDb, other, policy, .claimed e cover q)) :
    db = otherDb ∧ id = other ∧ guard = policy ∧ epoch = e ∧ E = cover ∧ p = q := by
  rw [project opened bound] at reply
  cases reply
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem wrong_epoch_no_reply [DecidableEq W] (opened : HotPublication.Opened H d0 t S T E epoch writer)
    {other : Nat} (different : other ≠ epoch)
    (bound : routed T writer = some ⟨db, id, .claim other guard p⟩) :
    replyAt t routed (some ((T, writer), epoch)) = none := by
  obtain ⟨g, gen, _, _⟩ := opened.genesis
  simp [replyAt, gen, bound, different]

end RTDB.System.Compose.SuccessorClaim
